//! Prevents macOS App Nap from throttling the embedded local server while
//! the desktop window is closed or occluded behind Cursor.

#[cfg(target_os = "macos")]
use objc2::{rc::Retained, runtime::ProtocolObject};
#[cfg(target_os = "macos")]
use objc2_foundation::{NSActivityOptions, NSObjectProtocol, NSProcessInfo, NSString};

pub(crate) struct AppNapGuard {
    #[cfg(target_os = "macos")]
    activity: Retained<ProtocolObject<dyn NSObjectProtocol>>,
}

#[cfg(target_os = "macos")]
impl Drop for AppNapGuard {
    fn drop(&mut self) {
        let process_info = NSProcessInfo::processInfo();
        // SAFETY: `self.activity` is the token returned by
        // `beginActivityWithOptions_reason` on this process.
        unsafe {
            process_info.endActivity(&self.activity);
        }
    }
}

pub(crate) fn disable() -> AppNapGuard {
    #[cfg(target_os = "macos")]
    {
        let process_info = NSProcessInfo::processInfo();
        let reason = NSString::from_str("Keep local Cursor BYOK proxy responsive in background");
        let activity = process_info.beginActivityWithOptions_reason(
            NSActivityOptions::UserInitiatedAllowingIdleSystemSleep,
            &reason,
        );
        tracing::info!("macOS App Nap disabled for background proxy server");
        AppNapGuard { activity }
    }
    #[cfg(not(target_os = "macos"))]
    {
        AppNapGuard {}
    }
}
