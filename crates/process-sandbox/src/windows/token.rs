//! Win32 受限主令牌（`WRITE_RESTRICTED | DISABLE_MAX_PRIVILEGE | LUA_TOKEN`）与低完整性标签（`S-1-16-4096`）。

use std::{collections::BTreeSet, ffi::c_void, ptr};

use sha2::{Digest, Sha256};
use uuid::Uuid;
use windows_sys::Win32::{
    Foundation::{CloseHandle, GetLastError, HANDLE, HLOCAL, INVALID_HANDLE_VALUE, LocalFree},
    Security::{
        Authorization::{ConvertSidToStringSidW, ConvertStringSidToSidW},
        CreateRestrictedToken, DISABLE_MAX_PRIVILEGE, GetTokenInformation, LUA_TOKEN, PSID,
        SID_AND_ATTRIBUTES, SetTokenInformation, TOKEN_ADJUST_DEFAULT, TOKEN_ADJUST_GROUPS,
        TOKEN_ASSIGN_PRIMARY, TOKEN_DUPLICATE, TOKEN_GROUPS, TOKEN_MANDATORY_LABEL, TOKEN_QUERY,
        TokenIntegrityLevel, TokenLogonSid, WRITE_RESTRICTED,
    },
    System::Threading::{GetCurrentProcess, OpenProcessToken},
};

use crate::error::ProcessSandboxError;

const WORLD_SID: &str = "S-1-1-0";
const LOW_INTEGRITY_SID: &str = "S-1-16-4096";
const SE_GROUP_INTEGRITY: u32 = 0x0000_0020;

/// RAII Win32 `HANDLE` 守卫（析构自动调用 `CloseHandle`，防止句柄泄漏）。
pub(super) struct OwnedHandle(HANDLE);

// SAFETY: Win32 内核句柄为不透明内核对象标识符，支持跨线程并发查询/终止，且 CloseHandle 仅在最后引用析构时调用一次。
#[expect(unsafe_code, reason = "Win32 HANDLE 为跨线程安全的不透明内核对象标识")]
unsafe impl Send for OwnedHandle {}

// SAFETY: 同上，仅对外暴露只读句柄值，销毁严格由所有权/Arc 析构保证单次关闭。
#[expect(unsafe_code, reason = "Win32 HANDLE 只读句柄值支持多线程并发传递")]
unsafe impl Sync for OwnedHandle {}

impl OwnedHandle {
    pub(super) fn from_raw(raw: HANDLE) -> Option<Self> {
        if raw.is_null() || raw == INVALID_HANDLE_VALUE {
            None
        } else {
            Some(Self(raw))
        }
    }

    pub(super) const fn as_raw(&self) -> HANDLE {
        self.0
    }

    pub(super) fn into_raw(self) -> HANDLE {
        let raw = self.0;
        std::mem::forget(self);
        raw
    }
}

impl Drop for OwnedHandle {
    fn drop(&mut self) {
        // SAFETY: self.0 由 from_raw 校验为非空且非 INVALID_HANDLE_VALUE 的独占有效句柄，仅在此处关闭一次。
        #[expect(unsafe_code, reason = "调用 Win32 CloseHandle 对称释放独占内核句柄")]
        unsafe {
            CloseHandle(self.0);
        }
    }
}

/// RAII Win32 `LocalAlloc` 内存块守卫（析构自动调用 `LocalFree`）。
pub(super) struct OwnedLocalMem(*mut c_void);

impl OwnedLocalMem {
    pub(super) fn from_raw(ptr: *mut c_void) -> Option<Self> {
        if ptr.is_null() { None } else { Some(Self(ptr)) }
    }

    pub(super) const fn as_ptr(&self) -> *mut c_void {
        self.0
    }
}

impl Drop for OwnedLocalMem {
    fn drop(&mut self) {
        #[expect(
            unsafe_code,
            reason = "调用 Win32 LocalFree 释放系统分配的 SID/SD 内存"
        )]
        // SAFETY: self.0 是由 Win32 LocalAlloc 系列 API 分配的非空独占指针，仅在此释放一次。
        unsafe {
            LocalFree(self.0 as HLOCAL);
        }
    }
}

pub(super) fn to_wide_null(text: &str) -> Vec<u16> {
    text.encode_utf16().chain(std::iter::once(0)).collect()
}

pub(super) fn convert_string_sid(sid_str: &str) -> Result<OwnedLocalMem, ProcessSandboxError> {
    let wide = to_wide_null(sid_str);
    let mut raw_sid: PSID = ptr::null_mut();
    // SAFETY: wide 为以 NUL 结尾的有效 UTF-16 缓冲区，raw_sid 为有效可写输出槽；成功返回的 SID 由 OwnedLocalMem 负责 LocalFree。
    #[expect(unsafe_code, reason = "调用 Win32 ConvertStringSidToSidW 解析 SID")]
    let ok = unsafe { ConvertStringSidToSidW(wide.as_ptr(), &raw mut raw_sid) };
    if ok == 0 {
        return Err(last_os_err("ConvertStringSidToSidW"));
    }
    OwnedLocalMem::from_raw(raw_sid).ok_or_else(|| last_os_err("ConvertStringSidToSidW"))
}

/// 派生兼容 `CreateRestrictedToken` 与 NTFS DACL 的唯一 NT 能力 SID（`S-1-5-21-*`）。
pub(super) fn build_capability_sid(seed: Option<&str>) -> String {
    let bytes: [u8; 16] = match seed {
        Some(text) => {
            let mut hasher = Sha256::new();
            hasher.update(b"pagent-process-sandbox:");
            hasher.update(text.as_bytes());
            let digest = hasher.finalize();
            let mut arr = [0u8; 16];
            if let Some(head) = digest.get(..16) {
                arr.copy_from_slice(head);
            }
            arr
        }
        None => *Uuid::new_v4().as_bytes(),
    };
    let [
        b0,
        b1,
        b2,
        b3,
        b4,
        b5,
        b6,
        b7,
        b8,
        b9,
        b10,
        b11,
        b12,
        b13,
        b14,
        b15,
    ] = bytes;
    let p0 = u32::from_le_bytes([b0, b1, b2, b3]);
    let p1 = u32::from_le_bytes([b4, b5, b6, b7]);
    let p2 = u32::from_le_bytes([b8, b9, b10, b11]);
    let p3 = u32::from_le_bytes([b12, b13, b14, b15]);
    format!("S-1-5-21-{p0}-{p1}-{p2}-{p3}")
}

/// 构造 `WRITE_RESTRICTED + Low Integrity` 主令牌：读走普通令牌 SID，写必须同时命中限制 SID ACE 与低完整性标签。
pub(super) fn create_write_restricted_token(
    capability_sids: &[String],
) -> Result<OwnedHandle, ProcessSandboxError> {
    let base_token = open_current_process_token()?;

    // 必须包含能力 SID、Everyone (S-1-1-0，供 CLR 与 \Device\Null) 及当前 Logon SID（供 user32 桌面初始化）
    let logon_sid = query_token_logon_sid(&base_token);
    let mut sid_set: BTreeSet<&str> = BTreeSet::new();
    for sid in capability_sids {
        sid_set.insert(sid.as_str());
    }
    sid_set.insert(WORLD_SID);
    if let Some(ref logon) = logon_sid {
        sid_set.insert(logon.as_str());
    }

    let mut owned_sids = Vec::with_capacity(sid_set.len());
    for sid_str in sid_set {
        owned_sids.push(convert_string_sid(sid_str)?);
    }

    let sids_to_restrict: Vec<SID_AND_ATTRIBUTES> = owned_sids
        .iter()
        .map(|mem| SID_AND_ATTRIBUTES {
            Sid: mem.as_ptr(),
            Attributes: 0,
        })
        .collect();

    let count = u32::try_from(sids_to_restrict.len()).unwrap_or(u32::MAX);
    let flags = WRITE_RESTRICTED | DISABLE_MAX_PRIVILEGE | LUA_TOKEN;
    let mut raw_restricted: HANDLE = ptr::null_mut();

    #[expect(
        unsafe_code,
        reason = "调用 Win32 CreateRestrictedToken 构造写受限主令牌"
    )]
    // SAFETY: base_token 为有效令牌句柄；sids_to_restrict 中的每个 Sid 指针均指向 owned_sids 持有的有效内存且在本调用期间存活。
    let ok = unsafe {
        CreateRestrictedToken(
            base_token.as_raw(),
            flags,
            0,
            ptr::null(),
            0,
            ptr::null(),
            count,
            sids_to_restrict.as_ptr(),
            &raw mut raw_restricted,
        )
    };
    if ok == 0 {
        return Err(last_os_err("CreateRestrictedToken"));
    }
    let restricted = OwnedHandle::from_raw(raw_restricted)
        .ok_or_else(|| last_os_err("CreateRestrictedToken"))?;

    apply_low_integrity_level(&restricted)?;
    Ok(restricted)
}

fn open_current_process_token() -> Result<OwnedHandle, ProcessSandboxError> {
    let desired = TOKEN_DUPLICATE
        | TOKEN_ASSIGN_PRIMARY
        | TOKEN_QUERY
        | TOKEN_ADJUST_DEFAULT
        | TOKEN_ADJUST_GROUPS;
    let mut raw: HANDLE = ptr::null_mut();
    // SAFETY: GetCurrentProcess 返回当前进程伪句柄，raw 为有效输出地址，成功返回的句柄交由 OwnedHandle 管理。
    #[expect(unsafe_code, reason = "调用 Win32 OpenProcessToken 打开当前进程令牌")]
    let ok = unsafe { OpenProcessToken(GetCurrentProcess(), desired, &raw mut raw) };
    if ok == 0 {
        return Err(last_os_err("OpenProcessToken"));
    }
    OwnedHandle::from_raw(raw).ok_or_else(|| last_os_err("OpenProcessToken"))
}

fn apply_low_integrity_level(token: &OwnedHandle) -> Result<(), ProcessSandboxError> {
    let low_sid = convert_string_sid(LOW_INTEGRITY_SID)?;
    let label = TOKEN_MANDATORY_LABEL {
        Label: SID_AND_ATTRIBUTES {
            Sid: low_sid.as_ptr(),
            Attributes: SE_GROUP_INTEGRITY,
        },
    };
    let size = u32::try_from(std::mem::size_of::<TOKEN_MANDATORY_LABEL>()).unwrap_or(0);
    #[expect(
        unsafe_code,
        reason = "调用 Win32 SetTokenInformation 设置 Low Integrity 级别"
    )]
    // SAFETY: token 为有效写受限令牌，label 内 Sid 指向存活的 low_sid，size 精确等于结构体字节长。
    let ok = unsafe {
        SetTokenInformation(
            token.as_raw(),
            TokenIntegrityLevel,
            (&raw const label).cast::<c_void>(),
            size,
        )
    };
    if ok == 0 {
        return Err(last_os_err("SetTokenInformation"));
    }
    Ok(())
}

fn query_token_logon_sid(token: &OwnedHandle) -> Option<String> {
    let mut needed: u32 = 0;
    // SAFETY: 首次传空缓冲区探测 TokenLogonSid 所需字节数，needed 为有效输出地址。
    #[expect(unsafe_code, reason = "探测 TokenLogonSid 缓冲区长度")]
    unsafe {
        GetTokenInformation(
            token.as_raw(),
            TokenLogonSid,
            ptr::null_mut(),
            0,
            &raw mut needed,
        );
    }
    let len = usize::try_from(needed).ok()?;
    if len < std::mem::size_of::<TOKEN_GROUPS>() {
        return None;
    }

    let mut buf = vec![0u8; len];
    #[expect(
        unsafe_code,
        reason = "调用 Win32 GetTokenInformation 读取登录会话 SID"
    )]
    // SAFETY: buf 已按探测长度分配足够空间，随后使用 ptr::read_unaligned 读取 TOKEN_GROUPS 头部。
    let ok = unsafe {
        GetTokenInformation(
            token.as_raw(),
            TokenLogonSid,
            buf.as_mut_ptr().cast::<c_void>(),
            needed,
            &raw mut needed,
        )
    };
    if ok == 0 {
        return None;
    }

    // SAFETY: GetTokenInformation 成功写入至少一个 TOKEN_GROUPS 头部，read_unaligned 避免任何对齐假设。
    #[expect(unsafe_code, reason = "非对齐安全读取 TOKEN_GROUPS 头部")]
    let groups: TOKEN_GROUPS = unsafe { ptr::read_unaligned(buf.as_ptr().cast::<TOKEN_GROUPS>()) };
    if groups.GroupCount < 1 {
        return None;
    }
    let first_sid = groups.Groups.first()?.Sid;
    if first_sid.is_null() {
        return None;
    }

    let mut str_ptr: *mut u16 = ptr::null_mut();
    #[expect(
        unsafe_code,
        reason = "调用 Win32 ConvertSidToStringSidW 转换 Logon SID"
    )]
    // SAFETY: first_sid 指向 buf 内部有效的 SID 内存，ConvertSidToStringSidW 分配的宽串由 OwnedLocalMem 释放。
    let conv_ok = unsafe { ConvertSidToStringSidW(first_sid, &raw mut str_ptr) };
    if conv_ok == 0 {
        return None;
    }
    let owned_str = OwnedLocalMem::from_raw(str_ptr.cast::<c_void>())?;
    // SAFETY: str_ptr 为 ConvertSidToStringSidW 返回的 NUL 结尾有效 UTF-16 字符串，存活至 owned_str 析构。
    #[expect(unsafe_code, reason = "读取 NUL 结尾 UTF-16 SID 字符串")]
    let wide_slice = unsafe {
        let mut n = 0usize;
        while *str_ptr.add(n) != 0 {
            n += 1;
        }
        std::slice::from_raw_parts(str_ptr, n)
    };
    let result = String::from_utf16(wide_slice).ok();
    drop(owned_str);
    result
}

pub(super) fn last_os_err(api: &'static str) -> ProcessSandboxError {
    // SAFETY: GetLastError 无前提条件，读取当前线程最后一次 Win32 错误码。
    #[expect(unsafe_code, reason = "读取当前线程 Win32 GetLastError 错误码")]
    let code = unsafe { GetLastError() };
    ProcessSandboxError::Os { api, code }
}
