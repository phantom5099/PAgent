//! Windows 原生进程启动（`CreateProcessAsUserW` / `CreateProcessW` + 并发句柄隔离锁 + `JobObject` 整树查杀）。

use std::{
    collections::BTreeMap,
    ffi::c_void,
    fs::File,
    os::windows::io::FromRawHandle,
    ptr,
    sync::{Arc, Mutex, OnceLock},
};

use tempfile::TempDir;
use windows_sys::Win32::{
    Foundation::{HANDLE, HANDLE_FLAG_INHERIT, SetHandleInformation, WAIT_OBJECT_0},
    Security::SECURITY_ATTRIBUTES,
    System::{
        Environment::{FreeEnvironmentStringsW, GetEnvironmentStringsW},
        JobObjects::{
            AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
            JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
            SetInformationJobObject, TerminateJobObject,
        },
        Pipes::CreatePipe,
        Threading::{
            CREATE_SUSPENDED, CREATE_UNICODE_ENVIRONMENT, CreateProcessAsUserW, CreateProcessW,
            GetExitCodeProcess, INFINITE, PROCESS_INFORMATION, ResumeThread, STARTF_USESHOWWINDOW,
            STARTF_USESTDHANDLES, STARTUPINFOW, TerminateProcess, WaitForSingleObject,
        },
    },
    UI::WindowsAndMessaging::SW_HIDE,
};

use super::token::{OwnedHandle, last_os_err, to_wide_null};
use crate::{
    child::ConfinedChild,
    error::ProcessSandboxError,
    types::{Enforcement, SpawnSpec, StdinMode},
};

/// 进程级句柄继承互斥锁：确保并发创建子进程时匿名管道写端不被其他子进程误继承导致 EOF 挂死。
fn spawn_inherit_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

/// 持有 Windows 子进程句柄与 Job Object 句柄的 RAII 后端（析构即连带清理整个进程树）。
pub(crate) struct WindowsChildHandle {
    process: Arc<OwnedHandle>,
    job: Arc<OwnedHandle>,
}

/// 可并发触发 Windows 子进程树终止的轻量句柄（不与 `wait_exit_code` 竞争锁）。
#[derive(Clone)]
pub(crate) struct WindowsChildKiller {
    process: Arc<OwnedHandle>,
    job: Arc<OwnedHandle>,
}

impl WindowsChildKiller {
    pub(crate) fn terminate_tree(&self) -> Result<(), ProcessSandboxError> {
        #[expect(unsafe_code, reason = "调用 Win32 TerminateJobObject 终止整棵子进程树")]
        // SAFETY: self.job 已通过 AssignProcessToJobObject 成功绑定该子进程且为有效句柄。
        let ok = unsafe { TerminateJobObject(self.job.as_raw(), 1) };
        if ok != 0 {
            return Ok(());
        }
        #[expect(unsafe_code, reason = "调用 Win32 TerminateProcess 终止子进程")]
        // SAFETY: self.process 为有效子进程句柄，作为 Job 终止失败时的兜底。
        let proc_ok = unsafe { TerminateProcess(self.process.as_raw(), 1) };
        if proc_ok == 0 {
            return Err(last_os_err("TerminateProcess"));
        }
        Ok(())
    }
}

impl WindowsChildHandle {
    pub(crate) fn killer(&self) -> WindowsChildKiller {
        WindowsChildKiller {
            process: Arc::clone(&self.process),
            job: Arc::clone(&self.job),
        }
    }

    pub(crate) fn wait_exit_code(&mut self) -> Result<i32, ProcessSandboxError> {
        #[expect(unsafe_code, reason = "调用 Win32 WaitForSingleObject 等待子进程退出")]
        // SAFETY: self.process 为有效子进程句柄，阻塞等待其信号就绪。
        let wait_res = unsafe { WaitForSingleObject(self.process.as_raw(), INFINITE) };
        if wait_res != WAIT_OBJECT_0 {
            return Err(last_os_err("WaitForSingleObject"));
        }
        let mut code: u32 = 1;
        #[expect(unsafe_code, reason = "调用 Win32 GetExitCodeProcess 读取退出码")]
        // SAFETY: self.process 为已退出子进程句柄，code 为有效输出地址。
        let ok = unsafe { GetExitCodeProcess(self.process.as_raw(), &raw mut code) };
        if ok == 0 {
            return Err(last_os_err("GetExitCodeProcess"));
        }
        // 保留完整 32 位位模式（含 0xC0000142 等 Windows NTSTATUS 退出码）
        Ok(code.cast_signed())
    }
}

pub(super) fn spawn_with_optional_token(
    spec: &SpawnSpec,
    extra_env: &[(&str, &str)],
    token: Option<&OwnedHandle>,
    enforcement: Enforcement,
    temp_dir: Option<TempDir>,
) -> Result<ConfinedChild, ProcessSandboxError> {
    let job = create_kill_on_close_job()?;
    let mut cmd_line = to_wide_null(&build_windows_command_line(&spec.program, &spec.args));
    let cwd_wide = to_wide_null(&spec.cwd.to_string_lossy());
    let mut desktop_wide = to_wide_null("");
    let env_block = (!spec.env_overrides.is_empty() || !extra_env.is_empty())
        .then(|| build_merged_unicode_env(&spec.env_overrides, extra_env));
    let env_ptr = env_block
        .as_ref()
        .map_or(ptr::null(), |b| b.as_ptr().cast::<c_void>());

    let (process, thread, stdin_write, stdout_read, stderr_read) = {
        let _spawn_guard = spawn_inherit_lock()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (stdout_read, stdout_write) = create_inheritable_pipe()?;
        let (stderr_read, stderr_write) = create_inheritable_pipe()?;
        let (stdin_read, stdin_write) = create_inheritable_stdin_pipe()?;

        let mut startup = build_startup_info(
            desktop_wide.as_mut_ptr(),
            stdin_read.as_raw(),
            stdout_write.as_raw(),
            stderr_write.as_raw(),
        );
        let (process, thread) = create_suspended_process(
            token,
            &mut cmd_line,
            cwd_wide.as_ptr(),
            env_ptr,
            &mut startup,
        )?;
        // 仍在继承互斥锁内立即关闭子端写句柄，杜绝并发 CreateProcess 跨子进程继承泄漏
        drop(stdout_write);
        drop(stderr_write);
        drop(stdin_read);
        let kept_stdin = match spec.stdin {
            StdinMode::Null => {
                drop(stdin_write);
                None
            }
            StdinMode::Piped => Some(stdin_write),
        };
        (process, thread, kept_stdin, stdout_read, stderr_read)
    };

    bind_job_and_resume(&job, &process, &thread)?;
    drop(thread);

    #[expect(unsafe_code, reason = "将独占匿名管道读写句柄移交为 std::fs::File")]
    // SAFETY: stdin_write/stdout_read/stderr_read 为独占有效 Win32 管道句柄，into_raw 移交所有权给 std::fs::File。
    let (stdin_file, stdout_file, stderr_file) = unsafe {
        (
            stdin_write.map(|h| File::from_raw_handle(h.into_raw())),
            File::from_raw_handle(stdout_read.into_raw()),
            File::from_raw_handle(stderr_read.into_raw()),
        )
    };

    Ok(ConfinedChild::from_windows(
        WindowsChildHandle {
            process: Arc::new(process),
            job: Arc::new(job),
        },
        stdin_file,
        stdout_file,
        stderr_file,
        enforcement,
        temp_dir,
    ))
}

fn bind_job_and_resume(
    job: &OwnedHandle,
    process: &OwnedHandle,
    thread: &OwnedHandle,
) -> Result<(), ProcessSandboxError> {
    #[expect(unsafe_code, reason = "将暂停态子进程挂入 Job Object")]
    // SAFETY: job 与 process 均为有效句柄，在主线程恢复前挂接确保零子进程逃逸。
    let assigned = unsafe { AssignProcessToJobObject(job.as_raw(), process.as_raw()) };
    if assigned == 0 {
        let err = last_os_err("AssignProcessToJobObject");
        terminate_suspended(process);
        return Err(err);
    }

    #[expect(unsafe_code, reason = "恢复暂停态子进程主线程执行")]
    // SAFETY: thread 为以 CREATE_SUSPENDED 启动的有效主线程句柄。
    let resumed = unsafe { ResumeThread(thread.as_raw()) };
    if resumed == u32::MAX {
        let err = last_os_err("ResumeThread");
        terminate_suspended(process);
        return Err(err);
    }
    Ok(())
}

fn terminate_suspended(process: &OwnedHandle) {
    #[expect(unsafe_code, reason = "清理启动失败的暂停态子进程")]
    // SAFETY: process 为有效子进程句柄，用于错误路径对称终止防残留。
    unsafe {
        TerminateProcess(process.as_raw(), 1);
    }
}

fn build_startup_info(
    desktop_ptr: *mut u16,
    stdin: HANDLE,
    stdout: HANDLE,
    stderr: HANDLE,
) -> STARTUPINFOW {
    #[expect(unsafe_code, reason = "零初始化 Win32 STARTUPINFOW POD 结构")]
    // SAFETY: STARTUPINFOW 为纯 C POD 结构体，全零初始化后再填入 cb 与句柄字段安全合法。
    let mut info: STARTUPINFOW = unsafe { std::mem::zeroed() };
    info.cb = u32::try_from(std::mem::size_of::<STARTUPINFOW>()).unwrap_or(0);
    info.lpDesktop = desktop_ptr;
    info.dwFlags = STARTF_USESTDHANDLES | STARTF_USESHOWWINDOW;
    info.wShowWindow = u16::try_from(SW_HIDE).unwrap_or(0);
    info.hStdInput = stdin;
    info.hStdOutput = stdout;
    info.hStdError = stderr;
    info
}

fn create_suspended_process(
    token: Option<&OwnedHandle>,
    cmd_line: &mut [u16],
    cwd_ptr: *const u16,
    env_ptr: *const c_void,
    startup: &mut STARTUPINFOW,
) -> Result<(OwnedHandle, OwnedHandle), ProcessSandboxError> {
    #[expect(unsafe_code, reason = "零初始化 Win32 PROCESS_INFORMATION POD 结构")]
    // SAFETY: PROCESS_INFORMATION 为纯 C POD 结构体，全零初始化用于接收输出句柄。
    let mut proc_info: PROCESS_INFORMATION = unsafe { std::mem::zeroed() };
    let creation_flags = CREATE_UNICODE_ENVIRONMENT | CREATE_SUSPENDED;
    let created = match token {
        Some(tok) => {
            #[expect(
                unsafe_code,
                reason = "调用 Win32 CreateProcessAsUserW 在受限令牌下启动子进程"
            )]
            // SAFETY: 所有指针指向调用方有效且以 NUL 结尾的 UTF-16 缓冲区，tok 为有效主令牌句柄。
            unsafe {
                CreateProcessAsUserW(
                    tok.as_raw(),
                    ptr::null(),
                    cmd_line.as_mut_ptr(),
                    ptr::null(),
                    ptr::null(),
                    1,
                    creation_flags,
                    env_ptr,
                    cwd_ptr,
                    startup,
                    &raw mut proc_info,
                )
            }
        }
        None => {
            #[expect(
                unsafe_code,
                reason = "调用 Win32 CreateProcessW 启动非受限子进程并挂接 Job Object"
            )]
            // SAFETY: 所有指针指向调用方有效且以 NUL 结尾的 UTF-16 缓冲区。
            unsafe {
                CreateProcessW(
                    ptr::null(),
                    cmd_line.as_mut_ptr(),
                    ptr::null(),
                    ptr::null(),
                    1,
                    creation_flags,
                    env_ptr,
                    cwd_ptr,
                    startup,
                    &raw mut proc_info,
                )
            }
        }
    };
    if created == 0 {
        return Err(last_os_err(if token.is_some() {
            "CreateProcessAsUserW"
        } else {
            "CreateProcessW"
        }));
    }
    let process =
        OwnedHandle::from_raw(proc_info.hProcess).ok_or_else(|| last_os_err("CreateProcess"))?;
    let thread =
        OwnedHandle::from_raw(proc_info.hThread).ok_or_else(|| last_os_err("CreateProcess"))?;
    Ok((process, thread))
}

fn create_inheritable_pipe() -> Result<(OwnedHandle, OwnedHandle), ProcessSandboxError> {
    let sa = SECURITY_ATTRIBUTES {
        nLength: u32::try_from(std::mem::size_of::<SECURITY_ATTRIBUTES>()).unwrap_or(0),
        lpSecurityDescriptor: ptr::null_mut(),
        bInheritHandle: 1,
    };
    let mut read_raw: HANDLE = ptr::null_mut();
    let mut write_raw: HANDLE = ptr::null_mut();
    #[expect(unsafe_code, reason = "调用 Win32 CreatePipe 创建子进程输出管道")]
    // SAFETY: sa 与输出指针均指向本栈帧有效内存，成功返回的管道句柄由 OwnedHandle 接管。
    let ok = unsafe { CreatePipe(&raw mut read_raw, &raw mut write_raw, &raw const sa, 0) };
    if ok == 0 {
        return Err(last_os_err("CreatePipe"));
    }
    let read_h = OwnedHandle::from_raw(read_raw).ok_or_else(|| last_os_err("CreatePipe"))?;
    let write_h = OwnedHandle::from_raw(write_raw).ok_or_else(|| last_os_err("CreatePipe"))?;
    #[expect(unsafe_code, reason = "清除父进程侧管道读端继承标记")]
    // SAFETY: read_h 为有效管道读句柄，清除继承位防子进程泄漏持有。
    let info_ok = unsafe { SetHandleInformation(read_h.as_raw(), HANDLE_FLAG_INHERIT, 0) };
    if info_ok == 0 {
        return Err(last_os_err("SetHandleInformation(pipe)"));
    }
    Ok((read_h, write_h))
}

fn create_inheritable_stdin_pipe() -> Result<(OwnedHandle, OwnedHandle), ProcessSandboxError> {
    let sa = SECURITY_ATTRIBUTES {
        nLength: u32::try_from(std::mem::size_of::<SECURITY_ATTRIBUTES>()).unwrap_or(0),
        lpSecurityDescriptor: ptr::null_mut(),
        bInheritHandle: 1,
    };
    let mut read_raw: HANDLE = ptr::null_mut();
    let mut write_raw: HANDLE = ptr::null_mut();
    #[expect(
        unsafe_code,
        reason = "创建标准输入匿名管道（Null 模式下立即关写端产生 EOF，Piped 模式下移交父端）"
    )]
    // SAFETY: sa 与输出指针均指向本栈帧有效内存，返回句柄所有权立即交由 OwnedHandle 托管。
    let ok = unsafe { CreatePipe(&raw mut read_raw, &raw mut write_raw, &raw const sa, 0) };
    if ok == 0 {
        return Err(last_os_err("CreatePipe(stdin)"));
    }
    let read_h = OwnedHandle::from_raw(read_raw).ok_or_else(|| last_os_err("CreatePipe(stdin)"))?;
    let write_h =
        OwnedHandle::from_raw(write_raw).ok_or_else(|| last_os_err("CreatePipe(stdin)"))?;
    #[expect(unsafe_code, reason = "清除 stdin 写端继承位防子进程泄漏持有")]
    // SAFETY: write_h 为有效管道写端，清除继承位防跨子进程泄漏（Null 模式随即 drop，Piped 模式交父端）。
    let info_ok = unsafe { SetHandleInformation(write_h.as_raw(), HANDLE_FLAG_INHERIT, 0) };
    if info_ok == 0 {
        return Err(last_os_err("SetHandleInformation(stdin)"));
    }
    Ok((read_h, write_h))
}

fn create_kill_on_close_job() -> Result<OwnedHandle, ProcessSandboxError> {
    #[expect(unsafe_code, reason = "调用 Win32 CreateJobObjectW 创建进程树回收对象")]
    // SAFETY: 创建匿名 Job Object，空安全属性与空名称合法。
    let raw = unsafe { CreateJobObjectW(ptr::null(), ptr::null()) };
    let job = OwnedHandle::from_raw(raw).ok_or_else(|| last_os_err("CreateJobObjectW"))?;
    #[expect(unsafe_code, reason = "配置 JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE")]
    // SAFETY: JOBOBJECT_EXTENDED_LIMIT_INFORMATION 为纯 C POD 结构，全零初始化后设置 LimitFlags。
    let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { std::mem::zeroed() };
    info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    let size =
        u32::try_from(std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>()).unwrap_or(0);
    #[expect(
        unsafe_code,
        reason = "调用 Win32 SetInformationJobObject 绑定关停即杀策略"
    )]
    // SAFETY: job 为有效 Job Object 句柄，info 与 size 严格匹配结构体布局。
    let ok = unsafe {
        SetInformationJobObject(
            job.as_raw(),
            JobObjectExtendedLimitInformation,
            (&raw const info).cast::<c_void>(),
            size,
        )
    };
    if ok == 0 {
        return Err(last_os_err("SetInformationJobObject"));
    }
    Ok(job)
}

/// RAII Win32 环境块守卫（确保 `GetEnvironmentStringsW` 返回缓冲区对称释放）。
struct OwnedEnvBlock(*mut u16);

impl Drop for OwnedEnvBlock {
    fn drop(&mut self) {
        #[expect(unsafe_code, reason = "调用 Win32 FreeEnvironmentStringsW 释放环境块")]
        // SAFETY: self.0 由 GetEnvironmentStringsW 返回且非空，仅在此释放一次。
        unsafe {
            FreeEnvironmentStringsW(self.0);
        }
    }
}

fn build_merged_unicode_env(
    overrides: &BTreeMap<String, String>,
    extra_env: &[(&str, &str)],
) -> Vec<u16> {
    let mut merged: BTreeMap<String, (String, String)> = BTreeMap::new();
    for (k, v) in read_current_win32_env() {
        merged.insert(k.to_ascii_uppercase(), (k, v));
    }
    for (k, v) in overrides {
        merged.insert(k.to_ascii_uppercase(), (k.clone(), v.clone()));
    }
    for &(k, v) in extra_env {
        merged.insert(k.to_ascii_uppercase(), (k.to_owned(), v.to_owned()));
    }
    let mut block = Vec::new();
    for (k, v) in merged.into_values() {
        block.extend(k.encode_utf16());
        block.push(u16::from(b'='));
        block.extend(v.encode_utf16());
        block.push(0);
    }
    block.push(0);
    block
}

fn read_current_win32_env() -> Vec<(String, String)> {
    #[expect(
        unsafe_code,
        reason = "调用 Win32 GetEnvironmentStringsW 读取当前进程环境块"
    )]
    // SAFETY: GetEnvironmentStringsW 返回当前进程只读双 NUL 结尾 UTF-16 环境块，交由 OwnedEnvBlock 对称释放。
    let env_ptr = unsafe { GetEnvironmentStringsW() };
    if env_ptr.is_null() {
        return Vec::new();
    }
    let _guard = OwnedEnvBlock(env_ptr);
    let mut pairs = Vec::new();
    let mut offset = 0usize;
    #[expect(unsafe_code, reason = "顺序遍历双 NUL 结尾 UTF-16 环境块")]
    // SAFETY: env_ptr 为双 NUL 结尾有效 UTF-16 缓冲区，在 _guard 存活期内逐项读取直至遇空串。
    unsafe {
        loop {
            let mut len = 0usize;
            while *env_ptr.add(offset + len) != 0 {
                len += 1;
            }
            if len == 0 {
                break;
            }
            let slice = std::slice::from_raw_parts(env_ptr.add(offset), len);
            if let Ok(entry) = String::from_utf16(slice)
                && !entry.starts_with('=')
                && let Some((k, v)) = entry.split_once('=')
            {
                pairs.push((k.to_owned(), v.to_owned()));
            }
            offset += len + 1;
        }
    }
    pairs
}

fn build_windows_command_line(program: &str, args: &[String]) -> String {
    let lower = program.to_ascii_lowercase();
    if (lower == "cmd" || lower == "cmd.exe" || lower.ends_with("\\cmd.exe")) && args.len() >= 2 {
        let last_idx = args.len().saturating_sub(1);
        let flag_idx = last_idx.saturating_sub(1);
        if let (Some(flag), Some(raw_cmd)) = (args.get(flag_idx), args.get(last_idx))
            && (flag.eq_ignore_ascii_case("/c") || flag.eq_ignore_ascii_case("/k"))
        {
            let mut prefix = vec![quote_win_arg(program)];
            if let Some(before) = args.get(..=flag_idx) {
                for a in before {
                    prefix.push(quote_win_arg(a));
                }
            }
            return format!("{} \"{raw_cmd}\"", prefix.join(" "));
        }
    }
    let mut parts = Vec::with_capacity(args.len() + 1);
    parts.push(quote_win_arg(program));
    for arg in args {
        parts.push(quote_win_arg(arg));
    }
    parts.join(" ")
}

fn quote_win_arg(arg: &str) -> String {
    if arg.is_empty() {
        return "\"\"".to_owned();
    }
    let needs_quote = arg
        .chars()
        .any(|c| c.is_whitespace() || matches!(c, '"' | '&' | '|' | '<' | '>' | '^' | '(' | ')'));
    if !needs_quote {
        return arg.to_owned();
    }
    let mut out = String::with_capacity(arg.len() + 2);
    out.push('"');
    let mut backslashes = 0usize;
    for ch in arg.chars() {
        if ch == '\\' {
            backslashes += 1;
        } else if ch == '"' {
            for _ in 0..=(backslashes * 2) {
                out.push('\\');
            }
            out.push('"');
            backslashes = 0;
        } else {
            for _ in 0..backslashes {
                out.push('\\');
            }
            backslashes = 0;
            out.push(ch);
        }
    }
    for _ in 0..(backslashes * 2) {
        out.push('\\');
    }
    out.push('"');
    out
}
