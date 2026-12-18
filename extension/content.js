(() => {
  const PILL_ID = "openidm-floating-dl-pill";

  function isWatchPage() {
    const u = location.href;
    return (
      u.includes("youtube.com/watch") ||
      u.includes("youtube.com/shorts/") ||
      u.includes("tiktok.com/") ||
      u.includes("vimeo.com/")
    );
  }

  function findPlayerContainer() {
    return (
      document.querySelector("#movie_player") ||
      document.querySelector(".html5-video-player") ||
      document.querySelector("video")?.parentElement ||
      null
    );
  }

  function createDownloadIcon() {
    const svgNS = "http://www.w3.org/2000/svg";
    const svg = document.createElementNS(svgNS, "svg");
    svg.setAttribute("width", "16");
    svg.setAttribute("height", "16");
    svg.setAttribute("viewBox", "0 0 24 24");
    svg.setAttribute("fill", "none");
    svg.setAttribute("stroke", "#ffffff");
    svg.setAttribute("stroke-width", "1.8");
    svg.setAttribute("stroke-linecap", "round");
    svg.setAttribute("stroke-linejoin", "round");
    svg.setAttribute("aria-hidden", "true");

    const arrowStem = document.createElementNS(svgNS, "path");
    arrowStem.setAttribute("d", "M12 3v12");

    const arrowHead = document.createElementNS(svgNS, "path");
    arrowHead.setAttribute("d", "M7 10l5 5 5-5");

    const tray = document.createElementNS(svgNS, "path");
    tray.setAttribute("d", "M4 17v2a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2v-2");

    svg.appendChild(arrowStem);
    svg.appendChild(arrowHead);
    svg.appendChild(tray);
    return svg;
  }

  function ensureButton() {
    const existing = document.getElementById(PILL_ID);
    if (!isWatchPage()) {
      if (existing) existing.remove();
      return;
    }

    const player = findPlayerContainer();
    if (existing) {
      if (player && existing.parentElement !== player) {
        existing.remove();
      } else {
        return;
      }
    }

    const useInsidePlayer = Boolean(player);
    if (useInsidePlayer && getComputedStyle(player).position === "static") {
      player.style.position = "relative";
    }

    const pill = document.createElement("div");
    pill.id = PILL_ID;
    Object.assign(pill.style, {
      position: useInsidePlayer ? "absolute" : "fixed",
      top: useInsidePlayer ? "12px" : "74px",
      right: useInsidePlayer ? "12px" : "20px",
      zIndex: "2147483647",
      display: "inline-flex",
      alignItems: "center",
      padding: "4px",
      borderRadius: "12px",
      background: "rgba(38, 38, 38, 0.88)",
      backdropFilter: "blur(10px)",
      webkitBackdropFilter: "blur(10px)",
      border: "1px solid rgba(255, 255, 255, 0.10)",
      boxShadow: "0 4px 16px rgba(0, 0, 0, 0.35)",
      transition: "opacity 0.18s ease, transform 0.18s ease",
      opacity: useInsidePlayer ? "0" : "1",
      transform: useInsidePlayer ? "translateY(-4px)" : "translateY(0)",
      pointerEvents: useInsidePlayer ? "none" : "auto",
    });

    const btn = document.createElement("button");
    btn.type = "button";
    btn.title = "Download with OpenIDM";
    Object.assign(btn.style, {
      display: "inline-flex",
      alignItems: "center",
      gap: "7px",
      padding: "6px 12px",
      border: "none",
      outline: "none",
      borderRadius: "8px",
      background: "transparent",
      color: "#f3f4f6",
      fontFamily: '"Segoe UI", system-ui, -apple-system, sans-serif',
      fontSize: "13px",
      fontWeight: "500",
      lineHeight: "1",
      cursor: "pointer",
      whiteSpace: "nowrap",
      transition: "background 0.15s ease",
    });

    const icon = createDownloadIcon();
    const label = document.createElement("span");
    label.textContent = "Download";
    btn.appendChild(icon);
    btn.appendChild(label);
    pill.appendChild(btn);

    let isHoveringPill = false;
    let isBusy = false;
    let hideTimer = null;

    function showPill() {
      if (hideTimer) {
        clearTimeout(hideTimer);
        hideTimer = null;
      }
      pill.style.opacity = "1";
      pill.style.transform = "translateY(0)";
      pill.style.pointerEvents = "auto";
    }

    function scheduleHidePill() {
      if (!useInsidePlayer || isHoveringPill || isBusy) {
        return;
      }
      if (hideTimer) {
        clearTimeout(hideTimer);
      }
      hideTimer = setTimeout(() => {
        if (!isHoveringPill && !isBusy) {
          pill.style.opacity = "0";
          pill.style.transform = "translateY(-4px)";
          pill.style.pointerEvents = "none";
        }
      }, 180);
    }

    pill.addEventListener("mouseenter", () => {
      isHoveringPill = true;
      showPill();
    });
    pill.addEventListener("mouseleave", () => {
      isHoveringPill = false;
      scheduleHidePill();
    });

    btn.addEventListener("mouseenter", () => {
      btn.style.background = "rgba(255, 255, 255, 0.14)";
    });
    btn.addEventListener("mouseleave", () => {
      btn.style.background = "transparent";
    });

    btn.addEventListener("click", (e) => {
      e.stopPropagation();
      e.preventDefault();
      isBusy = true;
      showPill();
      label.textContent = "Sending...";
      chrome.runtime.sendMessage(
        { type: "OPENIDM_DOWNLOAD", url: location.href },
        (resp) => {
          if (resp && resp.ok) {
            label.textContent = "Sent ✓";
          } else {
            label.textContent = "Open OpenIDM!";
          }
          setTimeout(() => {
            label.textContent = "Download";
            isBusy = false;
            if (!isHoveringPill) {
              scheduleHidePill();
            }
          }, 2200);
        }
      );
    });

    if (useInsidePlayer) {
      player._openidmShow = showPill;
      player._openidmScheduleHide = scheduleHidePill;
      if (player.dataset.openidmBound !== "1") {
        player.dataset.openidmBound = "1";
        player.addEventListener("mousemove", (e) => {
          const rect = player.getBoundingClientRect();
          const distRight = rect.right - e.clientX;
          const distTop = e.clientY - rect.top;
          const inCorner =
            distRight >= 0 && distRight <= 260 && distTop >= 0 && distTop <= 110;

          if (inCorner) {
            player._openidmShow?.();
          } else {
            player._openidmScheduleHide?.();
          }
        });

        player.addEventListener("mouseleave", () => {
          player._openidmScheduleHide?.();
        });
      }
    }

    (player || document.body).appendChild(pill);
  }

  let lastUrl = location.href;
  setInterval(() => {
    if (location.href !== lastUrl) {
      lastUrl = location.href;
    }
    ensureButton();
  }, 800);

  ensureButton();
})();
