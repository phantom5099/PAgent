//! Windows NTFS 能力 SID 读写权限 DACL 授权、低完整性 SACL 标签与独占私有沙箱临时目录。

use std::{ffi::c_void, fs, path::Path, ptr};

use tempfile::TempDir;
use windows_sys::Win32::{
    Foundation::ERROR_SUCCESS,
    Security::{
        ACL,
        Authorization::{
            ConvertStringSecurityDescriptorToSecurityDescriptorW, EXPLICIT_ACCESS_W, GRANT_ACCESS,
            GetNamedSecurityInfoW, NO_MULTIPLE_TRUSTEE, SE_FILE_OBJECT, SetEntriesInAclW,
            SetNamedSecurityInfoW, TRUSTEE_IS_SID, TRUSTEE_IS_UNKNOWN, TRUSTEE_W,
        },
        CONTAINER_INHERIT_ACE, DACL_SECURITY_INFORMATION, GetSecurityDescriptorSacl,
        LABEL_SECURITY_INFORMATION, OBJECT_INHERIT_ACE, PSECURITY_DESCRIPTOR,
    },
    Storage::FileSystem::{
        DELETE, FILE_DELETE_CHILD, FILE_GENERIC_EXECUTE, FILE_GENERIC_READ, FILE_GENERIC_WRITE,
    },
};

use super::token::{OwnedLocalMem, convert_string_sid, last_os_err, to_wide_null};
use crate::error::ProcessSandboxError;

const SDDL_REVISION_1: u32 = 1;
const LOW_MANDATORY_LABEL_SDDL: &str = "S:(ML;OICI;NW;;;LW)";
// WRITE_RESTRICTED 令牌校验写访问时要求限制 SID 同时包含 SYNCHRONIZE/READ_CONTROL/读写位（仍受主令牌交集约束）
const FILE_CAPABILITY_ACCESS: u32 =
    FILE_GENERIC_READ | FILE_GENERIC_WRITE | FILE_GENERIC_EXECUTE | DELETE | FILE_DELETE_CHILD;

/// 为指定目录授予能力 SID 的继承式读写权限 DACL 及低完整性标签（不做永久缓存，防止目录重建后失权）。
pub(super) fn grant_directory_write(
    dir: &Path,
    capability_sid: &str,
) -> Result<(), ProcessSandboxError> {
    let canonical = fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
    let wide_path = to_wide_null(&canonical.to_string_lossy());
    apply_capability_write_dacl(&wide_path, capability_sid)?;
    apply_low_mandatory_label(&wide_path)?;
    Ok(())
}

/// 独占创建归属于本次受限运行的私有临时目录并授予能力 SID 权限（`TempDir` 析构自动清理）。
pub(super) fn create_private_sandbox_temp(
    capability_sid: &str,
) -> Result<TempDir, ProcessSandboxError> {
    let temp_dir = tempfile::Builder::new()
        .prefix("pagent-sbx-")
        .tempdir()
        .map_err(|source| ProcessSandboxError::Io {
            context: "create private sandbox temp dir",
            source,
        })?;
    grant_directory_write(temp_dir.path(), capability_sid)?;
    Ok(temp_dir)
}

fn apply_capability_write_dacl(
    wide_path: &[u16],
    capability_sid: &str,
) -> Result<(), ProcessSandboxError> {
    let mut old_dacl: *mut ACL = ptr::null_mut();
    let mut sd_raw: PSECURITY_DESCRIPTOR = ptr::null_mut();

    #[expect(unsafe_code, reason = "调用 Win32 GetNamedSecurityInfoW 读取现有 DACL")]
    // SAFETY: wide_path 为 NUL 结尾有效 UTF-16 路径；返回的 sd_raw 交由 OwnedLocalMem 负责 LocalFree，old_dacl 借用其内部内存。
    let get_err = unsafe {
        GetNamedSecurityInfoW(
            wide_path.as_ptr(),
            SE_FILE_OBJECT,
            DACL_SECURITY_INFORMATION,
            ptr::null_mut(),
            ptr::null_mut(),
            &raw mut old_dacl,
            ptr::null_mut(),
            &raw mut sd_raw,
        )
    };
    if get_err != ERROR_SUCCESS {
        return Err(ProcessSandboxError::Os {
            api: "GetNamedSecurityInfoW",
            code: get_err,
        });
    }
    let _sd_guard = OwnedLocalMem::from_raw(sd_raw);

    let owned_sid = convert_string_sid(capability_sid)?;
    let ea = EXPLICIT_ACCESS_W {
        grfAccessPermissions: FILE_CAPABILITY_ACCESS,
        grfAccessMode: GRANT_ACCESS,
        grfInheritance: OBJECT_INHERIT_ACE | CONTAINER_INHERIT_ACE,
        Trustee: TRUSTEE_W {
            pMultipleTrustee: ptr::null_mut(),
            MultipleTrusteeOperation: NO_MULTIPLE_TRUSTEE,
            TrusteeForm: TRUSTEE_IS_SID,
            TrusteeType: TRUSTEE_IS_UNKNOWN,
            ptstrName: owned_sid.as_ptr().cast::<u16>(),
        },
    };

    let mut new_dacl: *mut ACL = ptr::null_mut();
    #[expect(
        unsafe_code,
        reason = "调用 Win32 SetEntriesInAclW 合并能力 SID 写 ACE"
    )]
    // SAFETY: ea 中的 SID 指针指向存活的 owned_sid，old_dacl 指向存活的 _sd_guard；成功返回的 new_dacl 由 OwnedLocalMem 释放。
    let acl_err = unsafe { SetEntriesInAclW(1, &raw const ea, old_dacl, &raw mut new_dacl) };
    if acl_err != ERROR_SUCCESS || new_dacl.is_null() {
        return Err(ProcessSandboxError::Os {
            api: "SetEntriesInAclW",
            code: acl_err,
        });
    }
    let _new_dacl_guard = OwnedLocalMem::from_raw(new_dacl.cast::<c_void>());

    let mut mutable_path = wide_path.to_vec();
    #[expect(
        unsafe_code,
        reason = "调用 Win32 SetNamedSecurityInfoW 写入更新后的 DACL"
    )]
    // SAFETY: mutable_path 为 NUL 结尾可写 UTF-16 路径，new_dacl 指向存活的新 DACL。
    let set_err = unsafe {
        SetNamedSecurityInfoW(
            mutable_path.as_mut_ptr(),
            SE_FILE_OBJECT,
            DACL_SECURITY_INFORMATION,
            ptr::null_mut(),
            ptr::null_mut(),
            new_dacl,
            ptr::null_mut(),
        )
    };
    if set_err != ERROR_SUCCESS {
        return Err(ProcessSandboxError::Os {
            api: "SetNamedSecurityInfoW(DACL)",
            code: set_err,
        });
    }
    Ok(())
}

fn apply_low_mandatory_label(wide_path: &[u16]) -> Result<(), ProcessSandboxError> {
    let sddl = to_wide_null(LOW_MANDATORY_LABEL_SDDL);
    let mut sd_raw: PSECURITY_DESCRIPTOR = ptr::null_mut();
    #[expect(
        unsafe_code,
        reason = "调用 Win32 ConvertStringSecurityDescriptorToSecurityDescriptorW 解析低完整性标签"
    )]
    // SAFETY: sddl 为有效 NUL 结尾 UTF-16 串，返回的 sd_raw 交由 OwnedLocalMem 释放。
    let conv_ok = unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl.as_ptr(),
            SDDL_REVISION_1,
            &raw mut sd_raw,
            ptr::null_mut(),
        )
    };
    if conv_ok == 0 {
        return Err(last_os_err(
            "ConvertStringSecurityDescriptorToSecurityDescriptorW",
        ));
    }
    let _sd_guard = OwnedLocalMem::from_raw(sd_raw)
        .ok_or_else(|| last_os_err("ConvertStringSecurityDescriptorToSecurityDescriptorW"))?;

    let mut present: i32 = 0;
    let mut defaulted: i32 = 0;
    let mut sacl: *mut ACL = ptr::null_mut();
    #[expect(unsafe_code, reason = "提取低完整性 SACL 指针")]
    // SAFETY: sd_raw 由 _sd_guard 持有且非空，sacl 指针借用自 sd_raw 生命周期内有效。
    let sacl_ok = unsafe {
        GetSecurityDescriptorSacl(sd_raw, &raw mut present, &raw mut sacl, &raw mut defaulted)
    };
    if sacl_ok == 0 || present == 0 || sacl.is_null() {
        return Err(last_os_err("GetSecurityDescriptorSacl"));
    }

    let mut mutable_path = wide_path.to_vec();
    #[expect(
        unsafe_code,
        reason = "调用 Win32 SetNamedSecurityInfoW 设置目录低完整性标签"
    )]
    // SAFETY: mutable_path 为有效 NUL 结尾 UTF-16 路径，sacl 在 _sd_guard 存活期内有效。
    let set_err = unsafe {
        SetNamedSecurityInfoW(
            mutable_path.as_mut_ptr(),
            SE_FILE_OBJECT,
            LABEL_SECURITY_INFORMATION,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            sacl,
        )
    };
    if set_err != ERROR_SUCCESS {
        return Err(ProcessSandboxError::Os {
            api: "SetNamedSecurityInfoW(LABEL)",
            code: set_err,
        });
    }
    Ok(())
}
