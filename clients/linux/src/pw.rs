//! Portal ScreenCast frames. The PipeWire loop owns the remote and publishes
//! only complete, CPU-readable frames. No DMA-BUF modifiers are advertised.

use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::{Duration, Instant};

use pipewire as pw;
use pw::properties::properties;
use pw::spa;
use pw::spa::param::video::VideoFormat;
use pw::spa::pod::Pod;
use pw::stream::StreamState;

use crate::pixels::PixelFormat;
use crate::portal_dbus::{FrameSource, RawFrame};

const FIRST_FRAME_TIMEOUT: Duration = Duration::from_secs(5);
// The shortcut monitor has its own channel, independent of PipeWire events.
const STOP_POLL: Duration = Duration::from_millis(25);

#[derive(Default)]
struct State {
    frame: Option<Arc<RawFrame>>,
    error: Option<String>,
    stream: Option<StreamState>,
    format: Option<(VideoFormat, u32, u32)>,
    buffers: usize,
    processes: usize,
    rejected: Option<String>,
}

#[derive(Default)]
struct Frames {
    state: Mutex<State>,
    changed: Condvar,
}

impl Frames {
    fn fail(&self, reason: String) {
        let mut state = self.state.lock().unwrap();
        state.error.get_or_insert(reason);
        state.frame = None;
        self.changed.notify_all();
    }

    fn transition(&self, next: StreamState) {
        match next {
            StreamState::Error(reason) => self.fail(format!("pipewire stream: {reason}")),
            StreamState::Unconnected => self.fail("pipewire stream disconnected".into()),
            _ => self.state.lock().unwrap().stream = Some(next),
        }
    }

    fn publish(&self, frame: RawFrame) {
        let mut state = self.state.lock().unwrap();
        if state.error.is_none() {
            state.frame = Some(Arc::new(frame));
            self.changed.notify_all();
        }
    }

    fn wait(&self, timeout: Duration, cancelled: &mut dyn FnMut() -> bool) -> Result<(), String> {
        let start = Instant::now();
        loop {
            if cancelled() {
                return Err("Wayland capture cancelled by stop monitor".into());
            }
            let state = self.state.lock().unwrap();
            if let Some(err) = &state.error {
                return Err(err.clone());
            }
            if state.frame.is_some() {
                return Ok(());
            }
            let left = timeout.saturating_sub(start.elapsed());
            if left.is_zero() {
                return Err(format!(
                    "pipewire: timed out after {timeout:?} waiting for first frame (state={:?}, format={:?}, buffers={}, process callbacks={}, last rejection={})",
                    state.stream,
                    state.format,
                    state.buffers,
                    state.processes,
                    state.rejected.as_deref().unwrap_or("none")
                ));
            }
            drop(self.changed.wait_timeout(state, left.min(STOP_POLL)).unwrap());
        }
    }
}

pub struct PipeWireFrames {
    shared: Arc<Frames>,
    stop: pw::channel::Sender<()>,
    finished: mpsc::Receiver<()>,
}

impl FrameSource for PipeWireFrames {
    fn wait_ready(&self, cancelled: &mut dyn FnMut() -> bool) -> Result<(), String> {
        self.shared.wait(FIRST_FRAME_TIMEOUT, cancelled)?;
        if std::env::var_os("PIPEWIRE_DEBUG").is_some() {
            let f = self.latest()?;
            eprintln!(
                "pipewire: first frame ready ({}x{}, stride={})",
                f.width, f.height, f.stride
            );
        }
        Ok(())
    }

    fn latest(&self) -> Result<Arc<RawFrame>, String> {
        let state = self.shared.state.lock().unwrap();
        if let Some(err) = &state.error {
            return Err(err.clone());
        }
        state.frame.clone().ok_or_else(|| "pipewire: no current frame".into())
    }
}

impl Drop for PipeWireFrames {
    fn drop(&mut self) {
        let _ = self.stop.send(());
        // Allow listener, stream, registry and FD teardown even on CLI exit.
        // A stalled native call must not make cancellation unbounded.
        if let Err(mpsc::RecvTimeoutError::Timeout) = self.finished.recv_timeout(Duration::from_millis(500)) {
            eprintln!("pipewire: worker did not exit within 500ms");
        }
    }
}

fn layout(f: VideoFormat) -> Option<PixelFormat> {
    match f {
        VideoFormat::BGRx | VideoFormat::BGRA => Some(PixelFormat::BGRX),
        VideoFormat::RGBx | VideoFormat::RGBA => Some(PixelFormat::RGBX),
        _ => None,
    }
}

impl PipeWireFrames {
    pub fn start(fd: zbus::zvariant::OwnedFd, node: u32) -> Result<PipeWireFrames, String> {
        let shared = Arc::new(Frames::default());
        let (stop, stop_rx) = pw::channel::channel();
        let (done, finished) = mpsc::channel();
        let worker = shared.clone();
        std::thread::Builder::new()
            .name("freefall-pipewire".into())
            .spawn(move || {
                let result = run(fd.into(), node, worker.clone(), stop_rx);
                worker.fail(result.err().unwrap_or_else(|| "pipewire loop ended".into()));
                drop(worker);
                let _ = done.send(());
            })
            .map_err(|e| format!("pipewire thread: {e}"))?;
        Ok(Self { shared, stop, finished })
    }
}

fn run(
    fd: std::os::fd::OwnedFd,
    node: u32,
    shared: Arc<Frames>,
    stop: pw::channel::Receiver<()>,
) -> Result<(), String> {
    let error = |e: pw::Error| format!("pipewire: {e}");
    pw::init();
    let mainloop = pw::main_loop::MainLoopRc::new(None).map_err(error)?;
    let quit = mainloop.clone();
    let _stop = stop.attach(mainloop.loop_(), move |_| quit.quit());
    let context = pw::context::ContextRc::new(&mainloop, None).map_err(error)?;
    let core = context.connect_fd_rc(fd, None).map_err(error)?;
    let errors = shared.clone();
    let _core_listener = core
        .add_listener_local()
        .error(move |id, seq, res, msg| {
            errors.fail(format!("pipewire core: object {id}, seq {seq}, result {res}: {msg}"));
        })
        .register();

    // OpenPipeWireRemote hands off a connected socket. Registry events from
    // the portal can still be queued for its first proxy after the client.
    // Create our registry before exporting the ClientNode so those events
    // are decoded as registry events, not ClientNode transport messages.
    let registry = core.get_registry().map_err(error)?;
    let removed = shared.clone();
    let _registry_listener = registry
        .add_listener_local()
        .global_remove(move |id| {
            if id == node {
                removed.fail(format!("pipewire: portal source node {node} removed"));
            }
        })
        .register();

    let stream = pw::stream::StreamBox::new(
        &core,
        "freefall-capture",
        properties! {
            *pw::keys::MEDIA_TYPE => "Video",
            *pw::keys::MEDIA_CATEGORY => "Capture",
            *pw::keys::MEDIA_ROLE => "Screen",
        },
    )
    .map_err(error)?;
    let _listener = stream
        .add_local_listener_with_user_data(shared)
        .state_changed(|_, frames, _, next| frames.transition(next))
        .param_changed(|_, frames, id, param| {
            if id != spa::param::ParamType::Format.as_raw() {
                return;
            }
            let mut state = frames.state.lock().unwrap();
            state.frame = None;
            state.format = None;
            let Some(param) = param else { return };
            let mut info = spa::param::video::VideoInfoRaw::default();
            if info.parse(param).is_ok() {
                state.format = Some((info.format(), info.size().width, info.size().height));
            } else {
                state.rejected = Some("invalid raw video format".into());
            }
        })
        .add_buffer(|_, frames, _| frames.state.lock().unwrap().buffers += 1)
        .process(|stream, frames| {
            let format = {
                let mut state = frames.state.lock().unwrap();
                state.processes += 1;
                state.format
            };
            let Some(mut buffer) = stream.dequeue_buffer() else {
                return;
            };
            match read_frame(buffer.datas_mut(), format) {
                Ok(frame) => frames.publish(frame),
                Err(reason) => frames.state.lock().unwrap().rejected = Some(reason),
            }
        })
        .register()
        .map_err(error)?;
    let obj = spa::pod::object!(
        spa::utils::SpaTypes::ObjectParamFormat,
        spa::param::ParamType::EnumFormat,
        spa::pod::property!(
            spa::param::format::FormatProperties::MediaType,
            Id,
            spa::param::format::MediaType::Video
        ),
        spa::pod::property!(
            spa::param::format::FormatProperties::MediaSubtype,
            Id,
            spa::param::format::MediaSubtype::Raw
        ),
        spa::pod::property!(
            spa::param::format::FormatProperties::VideoFormat,
            Choice,
            Enum,
            Id,
            VideoFormat::BGRx,
            VideoFormat::BGRx,
            VideoFormat::BGRA,
            VideoFormat::RGBx,
            VideoFormat::RGBA
        ),
        spa::pod::property!(
            spa::param::format::FormatProperties::VideoSize,
            Choice,
            Range,
            Rectangle,
            spa::utils::Rectangle {
                width: 1920,
                height: 1080
            },
            spa::utils::Rectangle { width: 1, height: 1 },
            spa::utils::Rectangle {
                width: 8192,
                height: 8192
            }
        ),
        spa::pod::property!(
            spa::param::format::FormatProperties::VideoFramerate,
            Choice,
            Range,
            Fraction,
            spa::utils::Fraction { num: 5, denom: 1 },
            spa::utils::Fraction { num: 0, denom: 1 },
            spa::utils::Fraction { num: 30, denom: 1 }
        ),
    );
    let values =
        spa::pod::serialize::PodSerializer::serialize(std::io::Cursor::new(Vec::new()), &spa::pod::Value::Object(obj))
            .map_err(|_| "pipewire: serialize format pod")?
            .0
            .into_inner();
    let pod = Pod::from_bytes(&values).ok_or("pipewire: invalid format pod")?;
    stream
        .connect(
            spa::utils::Direction::Input,
            Some(node),
            pw::stream::StreamFlags::AUTOCONNECT | pw::stream::StreamFlags::MAP_BUFFERS,
            &mut [pod],
        )
        .map_err(error)?;
    mainloop.run();
    Ok(())
}

fn read_frame(data: &mut [spa::buffer::Data], format: Option<(VideoFormat, u32, u32)>) -> Result<RawFrame, String> {
    let (video, w, h) = format.ok_or("format not negotiated")?;
    let format = layout(video).ok_or_else(|| format!("unsupported layout {video:?}"))?;
    let d = data.first_mut().ok_or("no data plane")?;
    let kind = d.type_();
    // libspa's chunk() asserts on null, which would abort in this callback.
    if d.as_raw().chunk.is_null() {
        return Err("missing buffer chunk".into());
    }
    let chunk = d.chunk();
    let (offset, size, stride) = (chunk.offset() as usize, chunk.size() as usize, chunk.stride());
    let bytes = d.data().ok_or_else(|| format!("unmapped {kind:?} buffer"))?;
    let end = offset.saturating_add(size).min(bytes.len());
    let row = (w as usize).checked_mul(4).ok_or("row size overflow")?;
    let stride = if stride == 0 {
        row
    } else {
        usize::try_from(stride).map_err(|_| "negative stride")?
    };
    let required = stride.saturating_mul(h.saturating_sub(1) as usize).saturating_add(row);
    if w == 0 || h == 0 || stride < row || end.saturating_sub(offset) < required {
        return Err(format!(
            "invalid {kind:?} chunk: {w}x{h}, offset={offset}, size={size}, stride={stride}"
        ));
    }
    Ok(RawFrame {
        width: w,
        height: h,
        stride,
        format,
        data: bytes[offset..end].to_vec(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::monitor::{ChannelMonitor, Signal};
    use std::io::Read;
    use std::os::unix::net::UnixStream;

    fn pixel() -> RawFrame {
        RawFrame {
            width: 1,
            height: 1,
            stride: 4,
            format: PixelFormat::BGRX,
            data: vec![1, 2, 3, 0],
        }
    }

    #[test]
    fn delayed_frame_is_required_even_after_streaming() {
        let frames = Frames::default();
        frames.transition(StreamState::Paused);
        frames.transition(StreamState::Streaming);
        // Synchronize with a second stop check so the waiter has already
        // waited without a frame. No scheduling assumptions about the producer.
        std::thread::scope(|scope| {
            let (tx, rx) = mpsc::sync_channel(0);
            let producer = &frames;
            scope.spawn(move || {
                rx.recv().unwrap();
                producer.publish(pixel());
            });
            let mut polls = 0;
            frames
                .wait(Duration::from_secs(2), &mut || {
                    polls += 1;
                    if polls == 2 {
                        tx.send(()).unwrap();
                    }
                    false
                })
                .unwrap();
            assert!(polls >= 2);
            assert_eq!(frames.state.lock().unwrap().frame.as_ref().unwrap().data, pixel().data);
        });
    }

    #[test]
    fn timeout_reports_stream_and_rejected_buffer() {
        let frames = Frames::default();
        frames.transition(StreamState::Paused);
        frames.state.lock().unwrap().rejected = Some("unmapped DmaBuf".into());
        let start = Instant::now();
        let budget = Duration::from_millis(10);
        let err = frames.wait(budget, &mut || false).unwrap_err();
        assert!(start.elapsed() >= budget);
        assert!(err.contains("timed out") && err.contains("Paused") && err.contains("unmapped DmaBuf"));
    }

    #[test]
    fn stop_during_wait_and_lost_monitor_cancel_before_delivery() {
        let frames = Frames::default();
        let (mut monitor, tx) = ChannelMonitor::new();
        let mut polls = 0;
        let err = frames
            .wait(Duration::from_secs(1), &mut || {
                polls += 1;
                if polls == 2 {
                    tx.send(Signal::Stop).unwrap();
                }
                !monitor.drain().is_empty()
            })
            .unwrap_err();
        assert!(err.contains("cancelled"));
        drop(tx);
        frames.publish(pixel());
        assert!(
            frames
                .wait(Duration::ZERO, &mut || !monitor.drain().is_empty())
                .unwrap_err()
                .contains("cancelled")
        );
    }

    #[test]
    fn stream_error_is_terminal_and_survives_disconnect() {
        let frames = Frames::default();
        frames.publish(pixel());
        frames.transition(StreamState::Error("negotiation failed".into()));
        frames.transition(StreamState::Unconnected);
        frames.publish(pixel());
        let err = frames.wait(Duration::ZERO, &mut || false).unwrap_err();
        assert!(err.contains("negotiation failed"));
        assert!(frames.state.lock().unwrap().frame.is_none());
    }

    #[test]
    fn dropping_pending_capture_releases_remote_and_worker() {
        // Real PipeWire event loop, isolated socket pair, no daemon or display.
        let (local, mut peer) = UnixStream::pair().unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let capture = PipeWireFrames::start(std::os::fd::OwnedFd::from(local).into(), 42).unwrap();
        let mut byte = [0];
        peer.read_exact(&mut byte).unwrap(); // loop flushed its initial requests
        let shared = Arc::downgrade(&capture.shared);
        assert!(capture.wait_ready(&mut || true).unwrap_err().contains("cancelled"));
        drop(capture);
        let mut pending = Vec::new();
        peer.read_to_end(&mut pending).unwrap();
        assert!(shared.upgrade().is_none());
    }
}
