const LOCAL_HTTP_URL = "http://127.0.0.1:47392/download";
const HOST_NAME = "io.openidm.native";

chrome.runtime.onInstalled.addListener(() => {
  chrome.contextMenus.create({
    id: "openidm-download-link",
    title: "Download with OpenIDM",
    contexts: ["link", "video", "audio", "page"]
  });
});

chrome.contextMenus.onClicked.addListener(async (info) => {
  const url = info.linkUrl || info.srcUrl || info.pageUrl;
  if (!url) return;
  const cookie = await getCookieHeader(url, false);
  sendToOpenIDM(url, null, info.pageUrl || null, cookie, navigator.userAgent);
});

chrome.runtime.onMessage.addListener((msg, _sender, sendResponse) => {
  if (msg && msg.type === "OPENIDM_DOWNLOAD" && msg.url) {
    getCookieHeader(msg.url, false).then((cookie) => {
      sendToOpenIDM(
        msg.url,
        msg.filename || null,
        msg.referrer || null,
        cookie,
        navigator.userAgent
      ).then((ok) => {
        sendResponse({ ok });
      });
    });
    return true;
  }
});

chrome.downloads.onCreated.addListener(async (item) => {
  if (item.state && item.state !== "in_progress") {
    return;
  }
  if (item.startTime) {
    const startedMs = Date.parse(item.startTime);
    if (!Number.isNaN(startedMs) && Date.now() - startedMs > 15000) {
      return;
    }
  }
  const targetUrl = item.finalUrl || item.url;
  if (!targetUrl || targetUrl.startsWith("blob:") || targetUrl.startsWith("data:")) {
    return;
  }
  const cookie = await getCookieHeader(targetUrl, Boolean(item.incognito));
  const ok = await sendToOpenIDM(
    targetUrl,
    item.filename || null,
    item.referrer || null,
    cookie,
    navigator.userAgent
  );
  if (ok) {
    chrome.downloads.cancel(item.id, () => {
      chrome.downloads.erase({ id: item.id });
    });
  }
});

async function getCookieHeader(url, incognito = false) {
  try {
    if (!chrome.cookies || !chrome.cookies.getAll) return null;
    if (!url.startsWith("http://") && !url.startsWith("https://")) return null;
    let storeId = undefined;
    if (incognito && chrome.cookies.getAllCookieStores) {
      const stores = await chrome.cookies.getAllCookieStores();
      const incStore = stores.find((s) => s.id !== "0");
      if (incStore) storeId = incStore.id;
    }

    const baseQuery = storeId ? { url, storeId } : { url };
    const collected = [];
    const seen = new Set();
    const pushAll = (list) => {
      if (!Array.isArray(list)) return;
      for (const c of list) {
        if (!c || typeof c.name !== "string") continue;
        const key = `${c.name}\0${c.domain || ""}\0${c.path || ""}`;
        if (seen.has(key)) continue;
        seen.add(key);
        collected.push(c);
      }
    };

    pushAll(await chrome.cookies.getAll(baseQuery));
    try {
      pushAll(await chrome.cookies.getAll({ ...baseQuery, partitionKey: {} }));
    } catch (_) {
      // Ignore on browsers that do not support partitionKey
    }

    const pairs = [];
    for (const c of collected) {
      const name = c.name;
      const value = typeof c.value === "string" ? c.value : "";
      if (
        name.length > 0 &&
        /^[\x21-\x7E]+$/.test(name) &&
        !/[=;]/.test(name) &&
        /^[\x20-\x7E]*$/.test(value) &&
        !value.includes(";")
      ) {
        pairs.push(`${name}=${value}`);
      }
    }
    return pairs.length > 0 ? pairs.join("; ") : null;
  } catch (_) {
    return null;
  }
}

async function sendToOpenIDM(url, filename, referrer, cookie = null, userAgent = null) {
  const extensionVersion =
    chrome.runtime && chrome.runtime.getManifest ? chrome.runtime.getManifest().version : null;
  const hasCookiesPermission = Boolean(chrome.cookies && chrome.cookies.getAll);
  const payload = {
    action: "download",
    url,
    filename,
    referrer,
    cookie,
    userAgent,
    extensionVersion,
    hasCookiesPermission
  };
  try {
    const res = await fetch(LOCAL_HTTP_URL, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload)
    });
    if (res.ok) return true;
  } catch (_) {
    // Fallback to native messaging if HTTP endpoint is unreachable
  }

  return new Promise((resolve) => {
    chrome.runtime.sendNativeMessage(
      HOST_NAME,
      payload,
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
