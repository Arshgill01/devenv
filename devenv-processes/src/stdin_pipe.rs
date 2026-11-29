//! Open stdin for a process supervised by the native manager.
//!
//! The read end becomes the process's standard input. The write end is held
//! here and never written, for as long as the child handle exists. The
//! supervisor drops that handle only after it has waited on the process, so
//! exit and shutdown close the write end, and the next spawn installs a new
//! pipe. `std::io::pipe` sets `O_CLOEXEC` on both ends, so the child does not
//! inherit the write end and cannot hold the pipe open itself.

use std::os::fd::OwnedFd;

use process_wrap::tokio::{ChildWrapper, CommandWrap, CommandWrapper};

/// Attaches a private stdin pipe during spawn.
#[derive(Debug, Default)]
pub(crate) struct StdinPipe {
    write: Option<OwnedFd>,
}

impl CommandWrapper for StdinPipe {
    fn pre_spawn(
        &mut self,
        command: &mut tokio::process::Command,
        _core: &CommandWrap,
    ) -> std::io::Result<()> {
        let (read, write) = std::io::pipe()?;
        command.stdin(std::process::Stdio::from(read));
        self.write = Some(write.into());
        Ok(())
    }

    fn wrap_child(
        &mut self,
        child: Box<dyn ChildWrapper>,
        _core: &CommandWrap,
    ) -> std::io::Result<Box<dyn ChildWrapper>> {
        Ok(Box::new(StdinPipeChild {
            inner: child,
            _write: self.write.take(),
        }))
    }
}

/// Keeps the stdin write end alive until the child handle is dropped.
#[derive(Debug)]
struct StdinPipeChild {
    inner: Box<dyn ChildWrapper>,
    /// Never written. Closed when this wrapper is dropped.
    _write: Option<OwnedFd>,
}

impl ChildWrapper for StdinPipeChild {
    fn inner(&self) -> &dyn ChildWrapper {
        self.inner.as_ref()
    }

    fn inner_mut(&mut self) -> &mut dyn ChildWrapper {
        self.inner.as_mut()
    }

    fn into_inner(self: Box<Self>) -> Box<dyn ChildWrapper> {
        self.inner
    }
}
