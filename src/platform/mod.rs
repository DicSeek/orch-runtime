use std::{
    collections::BTreeMap,
    fs,
    io::{self, Read, Write},
    path::{Path, PathBuf},
    time::Duration,
};

use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio_util::sync::CancellationToken;

// Shared by every nested Git command and acceptance check in a finalization.
// Cooperative cancellation lets the command runner reap the complete Job Object
// before the finalizer records its recoverable outcome.
#[derive(Clone)]
pub struct OperationContext {
    pub deadline: tokio::time::Instant,
    pub cancel: CancellationToken,
}

tokio::task_local! {
    pub static OPERATION: OperationContext;
    pub static REQUEST_CANCEL: CancellationToken;
}

pub fn operation_limits(
    timeout: Duration,
    cancel: CancellationToken,
) -> (Duration, CancellationToken) {
    OPERATION
        .try_with(|ctx| {
            (
                timeout.min(
                    ctx.deadline
                        .saturating_duration_since(tokio::time::Instant::now()),
                ),
                ctx.cancel.clone(),
            )
        })
        .unwrap_or_else(|_| {
            (
                timeout,
                REQUEST_CANCEL.try_with(Clone::clone).unwrap_or(cancel),
            )
        })
}

pub const DEFAULT_MAX_OUTPUT_BYTES: usize = 1024 * 1024;

pub(crate) fn path_identity(path: &Path) -> String {
    let path = path.to_string_lossy();
    if cfg!(windows) {
        let path = path.replace('\\', "/");
        if let Some(unc) = path.strip_prefix("//?/UNC/") {
            return format!("//{unc}").to_lowercase();
        }
        path.strip_prefix("//?/").unwrap_or(&path).to_lowercase()
    } else {
        path.into_owned()
    }
}

pub(crate) fn canonicalize_existing_prefix(path: &Path) -> io::Result<PathBuf> {
    let abs = std::path::absolute(path)?;
    if let Ok(canon) = fs::canonicalize(&abs) {
        return Ok(canon);
    }
    let mut missing = Vec::new();
    let mut cur = abs.as_path();
    while let Some(parent) = cur.parent() {
        if let Some(name) = cur.file_name() {
            missing.push(name.to_os_string());
        }
        cur = parent;
        if let Ok(mut canon) = fs::canonicalize(cur) {
            for part in missing.iter().rev() {
                canon.push(part);
            }
            return Ok(canon);
        }
    }
    Ok(abs.components().collect())
}

#[cfg(windows)]
pub(crate) fn directory_identity(path: &Path) -> io::Result<String> {
    use std::os::windows::{
        fs::{MetadataExt, OpenOptionsExt},
        io::AsRawHandle,
    };
    use windows_sys::Win32::Storage::FileSystem::{
        FileIdInfo, GetFileInformationByHandleEx, FILE_ATTRIBUTE_REPARSE_POINT,
        FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_ID_INFO,
    };

    let directory = fs::OpenOptions::new()
        .read(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    let metadata = directory.metadata()?;
    if !metadata.is_dir() || metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected a regular directory",
        ));
    }
    let mut id: FILE_ID_INFO = unsafe { std::mem::zeroed() };
    if unsafe {
        GetFileInformationByHandleEx(
            directory.as_raw_handle(),
            FileIdInfo,
            (&raw mut id).cast(),
            std::mem::size_of::<FILE_ID_INFO>() as u32,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(format!(
        "{:x}:{}:{:x}",
        id.VolumeSerialNumber,
        hex::encode(id.FileId.Identifier),
        metadata.creation_time(),
    ))
}

#[cfg(not(windows))]
pub(crate) fn directory_identity(path: &Path) -> io::Result<String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;

        let metadata = fs::symlink_metadata(path)?;
        if !metadata.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected a regular directory",
            ));
        }
        Ok(format!(
            "{}:{}:{:?}",
            metadata.dev(),
            metadata.ino(),
            metadata.created().ok()
        ))
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Err(io::ErrorKind::Unsupported.into())
    }
}

fn open_scheduler_log(log_path: &Path) -> io::Result<fs::File> {
    fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_path)
}

#[derive(Debug, Error)]
pub enum PlatformError {
    #[error("io error: {0}")]
    Io(#[from] io::Error),
    #[error("win32 error in {op}: {source}")]
    Win32 {
        op: &'static str,
        #[source]
        source: io::Error,
    },
    #[error("another orch scheduler is already running for {db_path}")]
    AlreadyRunning { db_path: String },
    #[error("Windows host job prevents a detached scheduler; start `orch scheduler --config <path> --resident` with the same config outside that job")]
    UnsupportedHostJob,
    #[error("invalid command argument or path: {0}")]
    InvalidArgument(String),
}

#[derive(Clone, Debug)]
pub struct CommandSpec {
    pub program: PathBuf,
    pub args: Vec<String>,
    pub cwd: PathBuf,
    pub env: BTreeMap<String, String>,
    pub env_allowlist: Option<Vec<String>>,
    pub stdin_bytes: Option<Vec<u8>>,
    pub max_output_bytes: usize,
    /// Keep both ends for human diagnostics. Machine-readable commands keep
    /// their prefix-only capture and must still reject truncated output.
    pub(crate) diagnostic_tail: bool,
    pub(crate) batch_invocation: Option<(PathBuf, Vec<String>)>,
}

impl CommandSpec {
    pub fn new(program: impl Into<PathBuf>, args: Vec<String>, cwd: impl Into<PathBuf>) -> Self {
        Self {
            program: program.into(),
            args,
            cwd: cwd.into(),
            env: BTreeMap::new(),
            env_allowlist: None,
            stdin_bytes: None,
            max_output_bytes: DEFAULT_MAX_OUTPUT_BYTES,
            diagnostic_tail: false,
            batch_invocation: None,
        }
    }

    pub fn new_cmd_batch(
        batch_program: impl Into<PathBuf>,
        args: Vec<String>,
        cwd: impl Into<PathBuf>,
    ) -> Self {
        Self {
            program: PathBuf::from("cmd.exe"),
            args: args.clone(),
            cwd: cwd.into(),
            env: BTreeMap::new(),
            env_allowlist: None,
            stdin_bytes: None,
            max_output_bytes: DEFAULT_MAX_OUTPUT_BYTES,
            diagnostic_tail: false,
            batch_invocation: Some((batch_program.into(), args)),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CommandOutput {
    pub exit_code: Option<i32>,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub stdout_truncated: bool,
    pub stderr_truncated: bool,
    pub timed_out: bool,
    pub timeout_kind: Option<CommandTimeout>,
    pub canceled: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CommandTimeout {
    Idle,
    Wall,
}

impl CommandOutput {
    pub fn evidence(&self) -> serde_json::Value {
        serde_json::json!({"exit_code":self.exit_code,"timed_out":self.timed_out,"canceled":self.canceled,
            "stdout_truncated":self.stdout_truncated,"stderr_truncated":self.stderr_truncated,
            "complete":!self.stdout_truncated && !self.stderr_truncated,
            "stdout_retained_bytes":self.stdout.len(),"stderr_retained_bytes":self.stderr.len(),
            "stdout_retained_sha256":hex::encode(Sha256::digest(&self.stdout)),
            "stderr_retained_sha256":hex::encode(Sha256::digest(&self.stderr))})
    }

    pub fn success(&self) -> bool {
        !self.timed_out
            && !self.canceled
            && !self.stdout_truncated
            && !self.stderr_truncated
            && self.exit_code == Some(0)
    }
}

#[cfg(windows)]
mod win32 {
    use super::*;
    use std::{
        ffi::OsStr,
        future::pending,
        mem::{size_of, zeroed},
        os::windows::{
            ffi::OsStrExt,
            io::{AsRawHandle, FromRawHandle, OwnedHandle, RawHandle},
        },
        ptr,
        sync::{Arc, Mutex},
        time::Instant,
    };
    use windows_sys::Win32::{
        Foundation::{
            CloseHandle, GetLastError, SetHandleInformation, ERROR_ACCESS_DENIED,
            ERROR_ALREADY_EXISTS, FALSE, HANDLE, HANDLE_FLAG_INHERIT, INVALID_HANDLE_VALUE, TRUE,
            WAIT_OBJECT_0, WAIT_TIMEOUT,
        },
        Security::SECURITY_ATTRIBUTES,
        Storage::FileSystem::{
            GetFileAttributesW, FILE_ATTRIBUTE_REPARSE_POINT, INVALID_FILE_ATTRIBUTES,
        },
        System::{
            JobObjects::{
                AssignProcessToJobObject, CreateJobObjectW, IsProcessInJob,
                JobObjectBasicAccountingInformation, JobObjectExtendedLimitInformation,
                QueryInformationJobObject, SetInformationJobObject, TerminateJobObject,
                JOBOBJECT_BASIC_ACCOUNTING_INFORMATION, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
                JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
            },
            Threading::{
                CreateMutexW, CreateProcessW, DeleteProcThreadAttributeList, GetCurrentProcess,
                GetExitCodeProcess, InitializeProcThreadAttributeList, ResumeThread,
                TerminateProcess, UpdateProcThreadAttribute, WaitForSingleObject,
                CREATE_BREAKAWAY_FROM_JOB, CREATE_NO_WINDOW, CREATE_SUSPENDED,
                CREATE_UNICODE_ENVIRONMENT, EXTENDED_STARTUPINFO_PRESENT, INFINITE,
                PROCESS_INFORMATION, PROC_THREAD_ATTRIBUTE_HANDLE_LIST, STARTF_USESTDHANDLES,
                STARTUPINFOEXW,
            },
        },
    };

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn CreatePipe(
            hReadPipe: *mut HANDLE,
            hWritePipe: *mut HANDLE,
            lpPipeAttributes: *const SECURITY_ATTRIBUTES,
            nSize: u32,
        ) -> i32;
    }

    pub struct SingleInstanceGuard {
        handle: HANDLE,
    }

    // Win32 mutex created with bInitialOwner = FALSE can be closed from any thread.
    unsafe impl Send for SingleInstanceGuard {}
    unsafe impl Sync for SingleInstanceGuard {}

    impl SingleInstanceGuard {
        pub fn acquire(db_path: &Path) -> Result<Self, PlatformError> {
            let abs = std::path::absolute(db_path)?;
            let canonical = canonicalize_existing_prefix(&abs)?;
            let normalized = path_identity(&canonical);
            let digest = hex::encode(Sha256::digest(normalized.as_bytes()));
            let mutex_name = format!("Local\\OrchRuntime_{digest}");
            let name_w = to_wide_null(OsStr::new(&mutex_name));

            let handle = unsafe { CreateMutexW(ptr::null(), FALSE, name_w.as_ptr()) };
            if handle.is_null() {
                return Err(PlatformError::Win32 {
                    op: "CreateMutexW",
                    source: io::Error::last_os_error(),
                });
            }
            let last_err = unsafe { GetLastError() };
            if last_err == ERROR_ALREADY_EXISTS {
                unsafe { CloseHandle(handle) };
                return Err(PlatformError::AlreadyRunning {
                    db_path: abs.display().to_string(),
                });
            }
            Ok(Self { handle })
        }
    }

    impl Drop for SingleInstanceGuard {
        fn drop(&mut self) {
            if !self.handle.is_null() {
                unsafe {
                    CloseHandle(self.handle);
                }
                self.handle = ptr::null_mut();
            }
        }
    }

    pub(crate) struct SchedulerProcess(OwnedHandle);

    impl SchedulerProcess {
        pub fn try_wait(&mut self) -> io::Result<Option<bool>> {
            match unsafe { WaitForSingleObject(self.0.as_raw_handle(), 0) } {
                WAIT_TIMEOUT => Ok(None),
                WAIT_OBJECT_0 => {
                    let mut code = 0;
                    if unsafe { GetExitCodeProcess(self.0.as_raw_handle(), &mut code) } == 0 {
                        return Err(io::Error::last_os_error());
                    }
                    Ok(Some(code == 0))
                }
                _ => Err(io::Error::last_os_error()),
            }
        }
    }

    pub(crate) fn spawn_scheduler(
        config_path: &Path,
        log_path: &Path,
    ) -> Result<SchedulerProcess, PlatformError> {
        let exe = std::env::current_exe()?;
        let application = to_wide_null(exe.as_os_str());
        let mut command_line = Vec::new();
        for arg in [
            exe.as_os_str(),
            OsStr::new("scheduler"),
            OsStr::new("--config"),
            config_path.as_os_str(),
        ] {
            if !command_line.is_empty() {
                command_line.push(b' ' as u16);
            }
            append_quoted_arg(&mut command_line, &arg.to_string_lossy());
        }
        command_line.push(0);

        let null = fs::OpenOptions::new().read(true).write(true).open("NUL")?;
        let log = open_scheduler_log(log_path)?;
        let mut handles = [null.as_raw_handle(), log.as_raw_handle()];
        for &handle in &handles {
            if unsafe { SetHandleInformation(handle, HANDLE_FLAG_INHERIT, HANDLE_FLAG_INHERIT) }
                == 0
            {
                return Err(io::Error::last_os_error().into());
            }
        }
        // Restrict inheritance even when the frontend's RPC pipes are inheritable.
        let attributes = ProcThreadAttrList::with_handle_list(&mut handles)?;
        let mut startup: STARTUPINFOEXW = unsafe { zeroed() };
        startup.StartupInfo.cb = size_of::<STARTUPINFOEXW>() as u32;
        startup.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
        startup.StartupInfo.hStdInput = null.as_raw_handle();
        startup.StartupInfo.hStdOutput = null.as_raw_handle();
        startup.StartupInfo.hStdError = log.as_raw_handle();
        startup.lpAttributeList = attributes.as_ptr();

        let mut child: PROCESS_INFORMATION = unsafe { zeroed() };
        let created = unsafe {
            CreateProcessW(
                application.as_ptr(),
                command_line.as_mut_ptr(),
                ptr::null(),
                ptr::null(),
                TRUE,
                CREATE_NO_WINDOW
                    | EXTENDED_STARTUPINFO_PRESENT
                    | CREATE_BREAKAWAY_FROM_JOB
                    | CREATE_SUSPENDED,
                ptr::null(),
                ptr::null(),
                &startup.StartupInfo,
                &mut child,
            )
        };
        if created == 0 {
            let source = io::Error::last_os_error();
            if source.raw_os_error() == Some(ERROR_ACCESS_DENIED as i32)
                && process_in_job(unsafe { GetCurrentProcess() })?
            {
                return Err(PlatformError::UnsupportedHostJob);
            }
            return Err(PlatformError::Win32 {
                op: "CreateProcessW (scheduler)",
                source,
            });
        }

        let process = unsafe { OwnedHandle::from_raw_handle(child.hProcess) };
        let thread = unsafe { OwnedHandle::from_raw_handle(child.hThread) };
        // In a nested job, breakaway can succeed while a parent job still applies.
        let started = match process_in_job(process.as_raw_handle()) {
            Ok(true) => Err(PlatformError::UnsupportedHostJob),
            Ok(false) if unsafe { ResumeThread(thread.as_raw_handle()) } == u32::MAX => {
                Err(PlatformError::Win32 {
                    op: "ResumeThread (scheduler)",
                    source: io::Error::last_os_error(),
                })
            }
            Ok(false) => Ok(()),
            Err(err) => Err(err),
        };
        if let Err(err) = started {
            unsafe {
                TerminateProcess(process.as_raw_handle(), 1);
                WaitForSingleObject(process.as_raw_handle(), 5_000);
            }
            return Err(err);
        }
        Ok(SchedulerProcess(process))
    }

    fn process_in_job(process: HANDLE) -> Result<bool, PlatformError> {
        let mut in_job = FALSE;
        if unsafe { IsProcessInJob(process, ptr::null_mut(), &mut in_job) } == 0 {
            return Err(PlatformError::Win32 {
                op: "IsProcessInJob",
                source: io::Error::last_os_error(),
            });
        }
        Ok(in_job != FALSE)
    }

    struct JobGuard {
        handle: HANDLE,
    }

    unsafe impl Send for JobGuard {}
    unsafe impl Sync for JobGuard {}

    impl JobGuard {
        fn create() -> Result<Self, PlatformError> {
            let handle = unsafe { CreateJobObjectW(ptr::null(), ptr::null()) };
            if handle.is_null() {
                return Err(PlatformError::Win32 {
                    op: "CreateJobObjectW",
                    source: io::Error::last_os_error(),
                });
            }

            let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { zeroed() };
            // Enforce KILL_ON_JOB_CLOSE and never allow breakaway.
            info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;

            let ok = unsafe {
                SetInformationJobObject(
                    handle,
                    JobObjectExtendedLimitInformation,
                    (&raw const info).cast(),
                    size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
                )
            };
            if ok == 0 {
                let err = io::Error::last_os_error();
                unsafe { CloseHandle(handle) };
                return Err(PlatformError::Win32 {
                    op: "SetInformationJobObject",
                    source: err,
                });
            }

            Ok(Self { handle })
        }

        fn assign(&self, process: HANDLE) -> Result<(), PlatformError> {
            let ok = unsafe { AssignProcessToJobObject(self.handle, process) };
            if ok == 0 {
                return Err(PlatformError::Win32 {
                    op: "AssignProcessToJobObject",
                    source: io::Error::last_os_error(),
                });
            }
            Ok(())
        }

        fn terminate_and_wait(&mut self) {
            if self.handle.is_null() {
                return;
            }
            unsafe {
                let _ = TerminateJobObject(self.handle, 1);
            }
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                let mut acct: JOBOBJECT_BASIC_ACCOUNTING_INFORMATION = unsafe { zeroed() };
                let ok = unsafe {
                    QueryInformationJobObject(
                        self.handle,
                        JobObjectBasicAccountingInformation,
                        (&raw mut acct).cast(),
                        size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>() as u32,
                        ptr::null_mut(),
                    )
                };
                if ok == 0 || acct.ActiveProcesses == 0 || Instant::now() >= deadline {
                    break;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            unsafe {
                CloseHandle(self.handle);
            }
            self.handle = ptr::null_mut();
        }
    }

    impl Drop for JobGuard {
        fn drop(&mut self) {
            self.terminate_and_wait();
        }
    }

    struct ProcThreadAttrList {
        buf: Vec<u8>,
        initialized: bool,
    }

    impl ProcThreadAttrList {
        fn with_handle_list(handles: &mut [HANDLE]) -> Result<Self, PlatformError> {
            let mut size: usize = 0;
            unsafe {
                InitializeProcThreadAttributeList(ptr::null_mut(), 1, 0, &raw mut size);
            }
            if size == 0 {
                return Err(PlatformError::Win32 {
                    op: "InitializeProcThreadAttributeList(size)",
                    source: io::Error::last_os_error(),
                });
            }
            let mut buf = vec![0u8; size];
            let lp_attr = buf.as_mut_ptr().cast();
            let ok = unsafe { InitializeProcThreadAttributeList(lp_attr, 1, 0, &raw mut size) };
            if ok == 0 {
                return Err(PlatformError::Win32 {
                    op: "InitializeProcThreadAttributeList",
                    source: io::Error::last_os_error(),
                });
            }
            let list = Self {
                buf,
                initialized: true,
            };
            let ok = unsafe {
                UpdateProcThreadAttribute(
                    list.as_ptr(),
                    0,
                    PROC_THREAD_ATTRIBUTE_HANDLE_LIST as usize,
                    handles.as_mut_ptr().cast(),
                    std::mem::size_of_val(handles),
                    ptr::null_mut(),
                    ptr::null_mut(),
                )
            };
            if ok == 0 {
                return Err(PlatformError::Win32 {
                    op: "UpdateProcThreadAttribute",
                    source: io::Error::last_os_error(),
                });
            }
            Ok(list)
        }

        fn as_ptr(&self) -> windows_sys::Win32::System::Threading::LPPROC_THREAD_ATTRIBUTE_LIST {
            self.buf.as_ptr().cast_mut().cast()
        }
    }

    impl Drop for ProcThreadAttrList {
        fn drop(&mut self) {
            if self.initialized {
                unsafe {
                    DeleteProcThreadAttributeList(self.as_ptr());
                }
            }
        }
    }

    struct SpawnedProcess {
        proc_handle: Arc<OwnedHandle>,
        stdin_thread: std::thread::JoinHandle<()>,
        stdout_thread: std::thread::JoinHandle<(Vec<u8>, bool)>,
        stderr_thread: std::thread::JoinHandle<(Vec<u8>, bool)>,
    }

    fn spawn_in_job(
        spec: &CommandSpec,
        job: &JobGuard,
        activity: Option<Arc<Mutex<Instant>>>,
        observe_stdout: impl FnMut(&[u8]) -> bool + Send + 'static,
    ) -> Result<SpawnedProcess, PlatformError> {
        let program_str = spec.program.to_string_lossy();
        if program_str.trim().is_empty() || program_str.contains('\0') {
            return Err(PlatformError::InvalidArgument(
                "empty or NUL program".to_owned(),
            ));
        }
        for arg in &spec.args {
            if arg.contains('\0') {
                return Err(PlatformError::InvalidArgument(
                    "argument contains NUL".to_owned(),
                ));
            }
        }

        let (stdin_read, stdin_write) = create_inheritable_pipe(true)?;
        let (stdout_read, stdout_write) = create_inheritable_pipe(false)?;
        let (stderr_read, stderr_write) = create_inheritable_pipe(false)?;

        let mut inherit_handles = [
            stdin_read.as_raw(),
            stdout_write.as_raw(),
            stderr_write.as_raw(),
        ];
        let attr_list = ProcThreadAttrList::with_handle_list(&mut inherit_handles)?;

        let mut cmd_line = Vec::new();
        if let Some((batch_prog, batch_args)) = &spec.batch_invocation {
            let batch_str = batch_prog.to_string_lossy();
            let line = build_cmd_batch_command_line(&batch_str, batch_args)?;
            cmd_line.extend(line.encode_utf16());
        } else {
            append_quoted_arg(&mut cmd_line, &program_str);
            for arg in &spec.args {
                cmd_line.push(b' ' as u16);
                append_quoted_arg(&mut cmd_line, arg);
            }
        }
        cmd_line.push(0);

        let env_block = build_env_block(&spec.env, spec.env_allowlist.as_deref());
        let cwd_w = to_wide_null(spec.cwd.as_os_str());

        let mut si: STARTUPINFOEXW = unsafe { zeroed() };
        si.StartupInfo.cb = size_of::<STARTUPINFOEXW>() as u32;
        si.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
        si.StartupInfo.hStdInput = stdin_read.as_raw();
        si.StartupInfo.hStdOutput = stdout_write.as_raw();
        si.StartupInfo.hStdError = stderr_write.as_raw();
        si.lpAttributeList = attr_list.as_ptr();

        let mut pi: PROCESS_INFORMATION = unsafe { zeroed() };
        let mut flags = CREATE_SUSPENDED | CREATE_NO_WINDOW | EXTENDED_STARTUPINFO_PRESENT;
        let env_ptr = match &env_block {
            Some(block) => {
                flags |= CREATE_UNICODE_ENVIRONMENT;
                block.as_ptr().cast()
            }
            None => ptr::null(),
        };

        let created = unsafe {
            CreateProcessW(
                ptr::null(),
                cmd_line.as_mut_ptr(),
                ptr::null(),
                ptr::null(),
                TRUE,
                flags,
                env_ptr,
                cwd_w.as_ptr(),
                (&raw const si).cast(),
                &raw mut pi,
            )
        };

        drop(stdin_read);
        drop(stdout_write);
        drop(stderr_write);

        if created == 0 {
            return Err(PlatformError::Win32 {
                op: "CreateProcessW",
                source: io::Error::last_os_error(),
            });
        }

        let proc_handle = unsafe { OwnedHandle::from_raw_handle(pi.hProcess as RawHandle) };
        let thread_handle = unsafe { OwnedHandle::from_raw_handle(pi.hThread as RawHandle) };

        if let Err(err) = job.assign(proc_handle.as_raw()) {
            unsafe {
                TerminateProcess(proc_handle.as_raw(), 1);
                WaitForSingleObject(proc_handle.as_raw(), 5_000);
            }
            drop(thread_handle);
            drop(proc_handle);
            return Err(err);
        }

        let resume_res = unsafe { ResumeThread(thread_handle.as_raw()) };
        drop(thread_handle);
        if resume_res == u32::MAX {
            let err = io::Error::last_os_error();
            unsafe {
                TerminateProcess(proc_handle.as_raw(), 1);
                WaitForSingleObject(proc_handle.as_raw(), 5_000);
            }
            return Err(PlatformError::Win32 {
                op: "ResumeThread",
                source: err,
            });
        }

        let stdin_bytes = spec.stdin_bytes.clone();
        let stdin_thread = std::thread::spawn(move || {
            let mut file = fs::File::from(stdin_write.0);
            if let Some(bytes) = stdin_bytes {
                let _ = file.write_all(&bytes);
                let _ = file.flush();
            }
        });

        let max_out = spec.max_output_bytes;
        let diagnostic_tail = spec.diagnostic_tail;
        let stdout_activity = activity;
        let stdout_thread = std::thread::spawn(move || {
            read_bounded(
                fs::File::from(stdout_read.0),
                max_out,
                diagnostic_tail,
                stdout_activity.as_deref(),
                observe_stdout,
            )
        });
        let stderr_thread = std::thread::spawn(move || {
            read_bounded(
                fs::File::from(stderr_read.0),
                max_out,
                diagnostic_tail,
                None,
                |_| false,
            )
        });

        Ok(SpawnedProcess {
            proc_handle: Arc::new(proc_handle),
            stdin_thread,
            stdout_thread,
            stderr_thread,
        })
    }

    pub async fn run_command_with_timeouts_in_job(
        spec: CommandSpec,
        wall_timeout: Duration,
        idle_timeout: Option<Duration>,
        cancel_token: CancellationToken,
        observe_stdout: impl FnMut(&[u8]) -> bool + Send + 'static,
    ) -> Result<CommandOutput, PlatformError> {
        let (wall_timeout, cancel_token) = operation_limits(wall_timeout, cancel_token);
        if wall_timeout.is_zero() || cancel_token.is_cancelled() {
            return Ok(CommandOutput {
                exit_code: None,
                stdout: vec![],
                stderr: vec![],
                stdout_truncated: false,
                stderr_truncated: false,
                timed_out: wall_timeout.is_zero(),
                timeout_kind: wall_timeout.is_zero().then_some(CommandTimeout::Wall),
                canceled: cancel_token.is_cancelled(),
            });
        }
        let started = Instant::now();
        tracing::debug!(program = %spec.program.display(), cwd = %spec.cwd.display(), timeout_ms = wall_timeout.as_millis(), "starting external command");
        let activity = idle_timeout.map(|_| Arc::new(Mutex::new(started)));
        let mut job = JobGuard::create()?;
        let spawned = spawn_in_job(&spec, &job, activity.clone(), observe_stdout)?;

        let process_to_wait = Arc::clone(&spawned.proc_handle);
        let mut wait_join = tokio::task::spawn_blocking(move || unsafe {
            WaitForSingleObject(process_to_wait.as_raw(), INFINITE);
        });

        let mut timeout_kind = None;
        let mut canceled = false;

        let process_exited = tokio::select! {
            biased;
            _ = cancel_token.cancelled() => {
                canceled = true;
                false
            }
            _ = tokio::time::sleep(wall_timeout.saturating_sub(started.elapsed())) => {
                timeout_kind = Some(CommandTimeout::Wall);
                false
            }
            _ = wait_for_idle(idle_timeout.zip(activity.as_deref())) => {
                timeout_kind = Some(CommandTimeout::Idle);
                false
            }
            _ = &mut wait_join => true,
        };

        // Always close/terminate the Job Object so no lingering grandchild processes survive.
        job.terminate_and_wait();
        if !process_exited {
            let _ = wait_join.await;
        }

        let exit_code = if timeout_kind.is_some() || canceled {
            None
        } else {
            let mut code: u32 = 0;
            let ok = unsafe { GetExitCodeProcess(spawned.proc_handle.as_raw(), &raw mut code) };
            if ok != 0 {
                Some(code as i32)
            } else {
                None
            }
        };

        let _ = spawned.stdin_thread.join();
        let (stdout, stdout_truncated) = spawned
            .stdout_thread
            .join()
            .unwrap_or_else(|_| (vec![], true));
        let (stderr, stderr_truncated) = spawned
            .stderr_thread
            .join()
            .unwrap_or_else(|_| (vec![], true));

        Ok(CommandOutput {
            exit_code,
            stdout,
            stderr,
            stdout_truncated,
            stderr_truncated,
            timed_out: timeout_kind.is_some(),
            timeout_kind,
            canceled,
        })
    }

    async fn wait_for_idle(idle: Option<(Duration, &Mutex<Instant>)>) {
        let Some((limit, activity)) = idle else {
            return pending().await;
        };
        loop {
            let elapsed = activity.lock().expect("command activity lock").elapsed();
            if elapsed >= limit {
                return;
            }
            tokio::time::sleep(limit - elapsed).await;
        }
    }

    pub fn has_out_of_tree_reparse_point(
        root: &Path,
        rel_path: &str,
    ) -> Result<bool, PlatformError> {
        let canon_root = fs::canonicalize(root)?;
        let canon_root_norm = canon_root.to_string_lossy().to_lowercase();

        let mut current = root.to_path_buf();
        for comp in rel_path.split(['/', '\\']) {
            if comp.is_empty() || comp == "." {
                continue;
            }
            if comp == ".." {
                return Ok(true);
            }
            current.push(comp);
            let wide = to_wide_null(current.as_os_str());
            let attrs = unsafe { GetFileAttributesW(wide.as_ptr()) };
            if attrs == INVALID_FILE_ATTRIBUTES {
                break;
            }
            if (attrs & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
                match fs::canonicalize(&current) {
                    Ok(target) => {
                        let target_norm = target.to_string_lossy().to_lowercase();
                        if !is_path_within(&target_norm, &canon_root_norm) {
                            return Ok(true);
                        }
                    }
                    Err(_) => return Ok(true),
                }
            }
        }
        Ok(false)
    }

    fn is_path_within(target_lower: &str, root_lower: &str) -> bool {
        if target_lower == root_lower {
            return true;
        }
        let prefix = if root_lower.ends_with('\\') || root_lower.ends_with('/') {
            root_lower.to_owned()
        } else {
            format!("{root_lower}\\")
        };
        target_lower.starts_with(&prefix)
    }

    struct PipeEnd(OwnedHandle);

    impl PipeEnd {
        fn as_raw(&self) -> HANDLE {
            std::os::windows::io::AsRawHandle::as_raw_handle(&self.0) as HANDLE
        }
    }

    trait RawHandleExt {
        fn as_raw(&self) -> HANDLE;
    }

    impl RawHandleExt for OwnedHandle {
        fn as_raw(&self) -> HANDLE {
            std::os::windows::io::AsRawHandle::as_raw_handle(self) as HANDLE
        }
    }

    fn create_inheritable_pipe(child_reads: bool) -> Result<(PipeEnd, PipeEnd), PlatformError> {
        let mut read_h: HANDLE = ptr::null_mut();
        let mut write_h: HANDLE = ptr::null_mut();
        let sa = SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: ptr::null_mut(),
            bInheritHandle: TRUE,
        };
        let ok = unsafe { CreatePipe(&raw mut read_h, &raw mut write_h, &raw const sa, 0) };
        if ok == 0 || read_h == INVALID_HANDLE_VALUE || write_h == INVALID_HANDLE_VALUE {
            return Err(PlatformError::Win32 {
                op: "CreatePipe",
                source: io::Error::last_os_error(),
            });
        }
        let read_owned = unsafe { OwnedHandle::from_raw_handle(read_h as RawHandle) };
        let write_owned = unsafe { OwnedHandle::from_raw_handle(write_h as RawHandle) };

        // Clear inherit flag on the parent-side handle so it is not inherited by the child.
        let parent_handle = if child_reads {
            write_owned.as_raw()
        } else {
            read_owned.as_raw()
        };
        let ok = unsafe { SetHandleInformation(parent_handle, HANDLE_FLAG_INHERIT, 0) };
        if ok == 0 {
            return Err(PlatformError::Win32 {
                op: "SetHandleInformation",
                source: io::Error::last_os_error(),
            });
        }
        Ok((PipeEnd(read_owned), PipeEnd(write_owned)))
    }

    fn read_bounded(
        mut file: fs::File,
        max_bytes: usize,
        diagnostic_tail: bool,
        activity: Option<&Mutex<Instant>>,
        mut observe: impl FnMut(&[u8]) -> bool,
    ) -> (Vec<u8>, bool) {
        let mut out = Vec::new();
        let mut tail = std::collections::VecDeque::new();
        let tail_budget = if diagnostic_tail { max_bytes / 2 } else { 0 };
        let head_budget = max_bytes - tail_budget;
        let mut truncated = false;
        let mut buf = [0u8; 8192];
        loop {
            match file.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    let made_progress = observe(&buf[..n]);
                    if made_progress {
                        if let Some(activity) = activity {
                            *activity.lock().expect("command activity lock") = Instant::now();
                        }
                    }
                    let take = (head_budget - out.len()).min(n);
                    out.extend_from_slice(&buf[..take]);
                    if tail.len() + (n - take) > tail_budget {
                        truncated = true;
                    }
                    if tail_budget > 0 && n > take {
                        let chunk = &buf[take.max(n.saturating_sub(tail_budget))..n];
                        tail.drain(..(tail.len() + chunk.len()).saturating_sub(tail_budget));
                        tail.extend(chunk.iter().copied());
                    }
                }
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => {
                    tracing::error!(error = %err, "process output incomplete");
                    truncated = true;
                    break;
                }
            }
        }
        if truncated && tail_budget > 0 {
            // Drop split lines at the gap (including any partial credentials).
            const GAP: &[u8] = b"\n[... capture truncated ...]\n";
            let limit = out.len().saturating_sub(GAP.len());
            out.truncate(out[..limit].iter().rposition(|&b| b == b'\n').unwrap_or(0));
            out.extend_from_slice(&GAP[..head_budget.min(GAP.len())]);
            let skip = tail
                .iter()
                .position(|&b| b == b'\n')
                .map_or(tail.len(), |i| i + 1);
            tail.drain(..skip);
        }
        out.extend(tail);
        (out, truncated)
    }

    fn to_wide_null(s: &OsStr) -> Vec<u16> {
        s.encode_wide().chain(std::iter::once(0)).collect()
    }

    fn build_cmd_batch_command_line(
        batch_program: &str,
        args: &[String],
    ) -> Result<String, PlatformError> {
        if batch_program.trim().is_empty() || batch_program.contains(['\r', '\n', '\0', '"']) {
            return Err(PlatformError::InvalidArgument(
                "invalid batch program path".to_owned(),
            ));
        }
        let mut inner = format!("\"{batch_program}\"");
        for arg in args {
            if arg.contains(['\r', '\n', '\0']) {
                return Err(PlatformError::InvalidArgument(
                    "batch argument contains CR, LF, or NUL".to_owned(),
                ));
            }
            inner.push(' ');
            append_cmd_batch_arg(&mut inner, arg);
        }
        Ok(format!("cmd.exe /d /v:off /s /c \"{inner}\""))
    }

    fn append_cmd_batch_arg(out: &mut String, arg: &str) {
        if arg.is_empty() {
            out.push_str("\"\"");
            return;
        }
        let needs_quoting = arg.chars().any(|c| {
            matches!(
                c,
                ' ' | '\t' | '^' | '&' | '|' | '<' | '>' | '(' | ')' | '%' | '!' | '"'
            )
        });
        if !needs_quoting {
            out.push_str(arg);
            return;
        }
        out.push('"');
        for ch in arg.chars() {
            match ch {
                '"' => out.push_str("\"^\"\""),
                '%' => out.push_str("\"^%\""),
                _ => out.push(ch),
            }
        }
        out.push('"');
    }

    fn append_quoted_arg(cmd: &mut Vec<u16>, arg: &str) {
        let needs_quotes = arg.is_empty() || arg.chars().any(|c| c == ' ' || c == '\t' || c == '"');
        if !needs_quotes {
            cmd.extend(arg.encode_utf16());
            return;
        }
        cmd.push(b'"' as u16);
        let mut backslashes = 0usize;
        for c in arg.encode_utf16() {
            if c == b'\\' as u16 {
                backslashes += 1;
            } else if c == b'"' as u16 {
                for _ in 0..(backslashes * 2 + 1) {
                    cmd.push(b'\\' as u16);
                }
                backslashes = 0;
                cmd.push(b'"' as u16);
            } else {
                for _ in 0..backslashes {
                    cmd.push(b'\\' as u16);
                }
                backslashes = 0;
                cmd.push(c);
            }
        }
        for _ in 0..(backslashes * 2) {
            cmd.push(b'\\' as u16);
        }
        cmd.push(b'"' as u16);
    }

    fn build_env_block(
        overrides: &BTreeMap<String, String>,
        allowlist: Option<&[String]>,
    ) -> Option<Vec<u16>> {
        if overrides.is_empty() && allowlist.is_none() {
            return None;
        }
        let mut merged: BTreeMap<String, (String, String)> = BTreeMap::new();
        for (k, v) in std::env::vars() {
            if allowlist
                .is_some_and(|names| !names.iter().any(|name| name.eq_ignore_ascii_case(&k)))
            {
                continue;
            }
            merged.insert(k.to_ascii_uppercase(), (k, v));
        }
        for (k, v) in overrides {
            merged.insert(k.to_ascii_uppercase(), (k.clone(), v.clone()));
        }
        let mut block = Vec::new();
        for (k, v) in merged.into_values() {
            block.extend(k.encode_utf16());
            block.push(b'=' as u16);
            block.extend(v.encode_utf16());
            block.push(0);
        }
        if block.is_empty() {
            block.push(0);
        }
        block.push(0);
        Some(block)
    }
}

#[cfg(not(windows))]
mod non_win {
    use super::*;
    use std::process::{Child, Command, Stdio};

    pub(crate) struct SchedulerProcess(Child);

    impl SchedulerProcess {
        pub fn try_wait(&mut self) -> io::Result<Option<bool>> {
            self.0
                .try_wait()
                .map(|status| status.map(|status| status.success()))
        }
    }

    pub(crate) fn spawn_scheduler(
        config_path: &Path,
        log_path: &Path,
    ) -> Result<SchedulerProcess, PlatformError> {
        let mut command = Command::new(std::env::current_exe()?);
        command
            .arg("scheduler")
            .arg("--config")
            .arg(config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(open_scheduler_log(log_path)?);
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            command.process_group(0);
        }
        Ok(SchedulerProcess(command.spawn()?))
    }

    pub struct SingleInstanceGuard {
        _lock: fs::File,
    }

    impl SingleInstanceGuard {
        pub fn acquire(db_path: &Path) -> Result<Self, PlatformError> {
            let lock = fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(db_path.with_extension("scheduler.lock"))?;
            match lock.try_lock() {
                Ok(()) => Ok(Self { _lock: lock }),
                Err(fs::TryLockError::WouldBlock) => Err(PlatformError::AlreadyRunning {
                    db_path: db_path.display().to_string(),
                }),
                Err(fs::TryLockError::Error(err)) => Err(err.into()),
            }
        }
    }

    pub async fn run_command_with_timeouts_in_job(
        _spec: CommandSpec,
        _wall_timeout: Duration,
        _idle_timeout: Option<Duration>,
        _cancel_token: CancellationToken,
        _observe_stdout: impl FnMut(&[u8]) -> bool + Send + 'static,
    ) -> Result<CommandOutput, PlatformError> {
        Err(PlatformError::InvalidArgument(
            "run_command_in_job is only implemented on Windows".to_owned(),
        ))
    }

    pub fn has_out_of_tree_reparse_point(
        _root: &Path,
        _rel_path: &str,
    ) -> Result<bool, PlatformError> {
        Ok(false)
    }
}

#[cfg(windows)]
pub use win32::{
    has_out_of_tree_reparse_point, run_command_with_timeouts_in_job, SingleInstanceGuard,
};
#[cfg(windows)]
pub(crate) use win32::{spawn_scheduler, SchedulerProcess};

#[cfg(not(windows))]
pub use non_win::{
    has_out_of_tree_reparse_point, run_command_with_timeouts_in_job, SingleInstanceGuard,
};
#[cfg(not(windows))]
pub(crate) use non_win::{spawn_scheduler, SchedulerProcess};

pub async fn run_command_in_job(
    spec: CommandSpec,
    timeout: Duration,
    cancel_token: CancellationToken,
) -> Result<CommandOutput, PlatformError> {
    run_command_with_timeouts_in_job(spec, timeout, None, cancel_token, |_| false).await
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stderr_and_non_progress_stdout_do_not_reset_idle_timeout() {
        let script = "for ($i = 0; $i -lt 30; $i++) { [Console]::Error.WriteLine('reconnect'); [Console]::Out.WriteLine('noise'); Start-Sleep -Milliseconds 100 }";
        let spec = CommandSpec {
            program: PathBuf::from("powershell"),
            args: vec![
                "-NoProfile".to_owned(),
                "-NonInteractive".to_owned(),
                "-Command".to_owned(),
                script.to_owned(),
            ],
            cwd: std::env::current_dir().expect("cwd"),
            env: BTreeMap::new(),
            env_allowlist: None,
            stdin_bytes: None,
            max_output_bytes: 64 * 1024,
            diagnostic_tail: false,
            batch_invocation: None,
        };
        let output = run_command_with_timeouts_in_job(
            spec,
            Duration::from_secs(5),
            Some(Duration::from_millis(350)),
            CancellationToken::new(),
            |_| false,
        )
        .await
        .expect("run command");
        assert_eq!(output.timeout_kind, Some(CommandTimeout::Idle));
        assert!(output.timed_out);
    }

    #[test]
    fn single_instance_guard_matches_across_missing_nested_dirs_and_created_db() {
        use std::{
            ffi::OsString,
            os::windows::ffi::{OsStrExt, OsStringExt},
        };
        use windows_sys::Win32::Storage::FileSystem::GetShortPathNameW;

        let dir = tempfile::tempdir().expect("tempdir");
        let real_root = dir.path().join("long_account_name_directory");
        fs::create_dir_all(&real_root).expect("create real root");

        let wide: Vec<u16> = real_root
            .as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect();
        let mut buf = vec![0u16; 32768];
        let len = unsafe { GetShortPathNameW(wide.as_ptr(), buf.as_mut_ptr(), buf.len() as u32) };
        let short_or_alt_root = if len > 0 && (len as usize) < buf.len() {
            PathBuf::from(OsString::from_wide(&buf[..len as usize]))
        } else {
            real_root.clone()
        };

        let pre_create_db = short_or_alt_root.join("state").join("orch.sqlite3");
        let _guard = SingleInstanceGuard::acquire(&pre_create_db).expect("first acquire");

        fs::create_dir_all(real_root.join("state")).expect("create state dir");
        fs::write(real_root.join("state").join("orch.sqlite3"), b"").expect("create db file");

        let post_create_db = real_root.join("state").join("orch.sqlite3");
        assert!(
            matches!(
                SingleInstanceGuard::acquire(&post_create_db),
                Err(PlatformError::AlreadyRunning { .. })
            ),
            "mutex identity must match before and after nested state directory creation"
        );
    }
}
