const LOCAL_HTTP_URL = "http://127.0.0.1:47392/download";
const HOST_NAME = "io.openidm.native";

chrome.runtime.onInstalled.addListener(() => {
  chrome.contextMenus.create({
    id: "openidm-download-link",
    title: "Download with OpenIDM",
    contexts: ["link", "video", "audio", "page"]
  });
});

chrome.contextMenus.onClicked.addListener((info) => {
  const url = info.linkUrl || info.srcUrl || info.pageUrl;
  if (!url) return;
  sendToOpenIDM(url, null, info.pageUrl || null);
});

chrome.runtime.onMessage.addListener((msg, _sender, sendResponse) => {
  if (msg && msg.type === "OPENIDM_DOWNLOAD" && msg.url) {
    sendToOpenIDM(msg.url, msg.filename || null, msg.referrer || null).then((ok) => {
      sendResponse({ ok });
    });
    return true;
  }
});

chrome.downloads.onCreated.addListener((item) => {
  if (!item.url || item.url.startsWith("blob:") || item.url.startsWith("data:")) {
    return;
  }
  sendToOpenIDM(item.url, item.filename || null, item.referrer || null).then((ok) => {
    if (ok) {
      chrome.downloads.cancel(item.id, () => {
        chrome.downloads.erase({ id: item.id });
      });
    }
  });
});

async function sendToOpenIDM(url, filename, referrer) {
  try {
    const res = await fetch(LOCAL_HTTP_URL, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ action: "download", url, filename, referrer })
    });
    if (res.ok) return true;
  } catch (_) {
    // Fallback to native messaging if HTTP endpoint is unreachable
  }

  return new Promise((resolve) => {
    chrome.runtime.sendNativeMessage(
      HOST_NAME,
      { action: "download", url, filename, referrer },
      (response) => {
        if (chrome.runtime.lastError) {
          resolve(false);
        } else {
          resolve(Boolean(response && response.ok));
        }
      }
    );
  });
}
