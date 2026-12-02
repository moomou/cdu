use std::{ffi::CString, os::unix::ffi::OsStrExt, path::Path};

pub(crate) fn is_virtual(path: &Path) -> bool {
    let Ok(path) = CString::new(path.as_os_str().as_bytes()) else {
        return false;
    };
    let mut value = std::mem::MaybeUninit::<libc::statfs>::uninit();
    if unsafe { libc::statfs(path.as_ptr(), value.as_mut_ptr()) } != 0 {
        return false;
    }
    is_virtual_statfs(&unsafe { value.assume_init() })
}

#[cfg(target_os = "linux")]
fn is_virtual_statfs(value: &libc::statfs) -> bool {
    matches!(
        value.f_type as u64,
        0x9fa0
            | 0x62656572
            | 0x1cd1
            | 0x27e0eb
            | 0x63677270
            | 0x64626720
            | 0xcafe4a11
            | 0x74726163
            | 0x67596969
            | 0x19800202
            | 0x6e736673
    )
}

#[cfg(target_os = "macos")]
fn is_virtual_statfs(value: &libc::statfs) -> bool {
    let name: Vec<u8> = value
        .f_fstypename
        .iter()
        .map(|&byte| byte as u8)
        .take_while(|&byte| byte != 0)
        .collect();
    matches!(name.as_slice(), b"autofs" | b"devfs" | b"fdesc" | b"procfs")
}
