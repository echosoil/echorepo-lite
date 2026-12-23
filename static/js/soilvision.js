(() => {
  "use strict";
  const config = document.currentScript.dataset;
  const selector = "#tableWrap figure.thumb img, .popup-photo img";
  function button(label, style) {
    const node = document.createElement("button");
    node.type = "button";
    node.className = "btn btn-sm " + style;
    node.textContent = label;
    return node;
  }

  function preview(img) {
    const dialog = document.createElement("dialog");
    dialog.className = "rounded border shadow p-3";
    dialog.style.width = "min(92vw, 440px)";
    const canvas = document.createElement("canvas");
    canvas.className = "d-block mx-auto mb-2";
    canvas.style.cssText = "max-width:100%;max-height:40vh;object-fit:contain";
    const note = document.createElement("p");
    note.textContent = config.info;
    const result = document.createElement("p");
    result.setAttribute("role", "status");
    const send = button(config.send, "btn-success me-2");
    const close = button(config.close, "btn-outline-secondary");
    dialog.append(canvas, note, result, send, close);
    dialog.setAttribute("aria-label", config.action);
    document.body.append(dialog);
    const controller = new AbortController();
    close.onclick = () => dialog.close();
    dialog.onclose = () => { controller.abort(); dialog.remove(); };
    dialog.showModal();
    try {
      if (!img.naturalWidth || !img.naturalHeight) throw Error();
      const scale = Math.min(1, 1280 / Math.max(img.naturalWidth, img.naturalHeight));
      canvas.width = Math.max(1, Math.round(img.naturalWidth * scale));
      canvas.height = Math.max(1, Math.round(img.naturalHeight * scale));
      canvas.getContext("2d", {alpha: false}).drawImage(img, 0, 0, canvas.width, canvas.height);
      canvas.getContext("2d").getImageData(0, 0, 1, 1);
    } catch {
      send.disabled = true;
      result.textContent = config.error;
      return;
    }
    send.onclick = async () => {
      send.disabled = true;
      result.textContent = config.loading;
      try {
        const png = await new Promise(resolve => canvas.toBlob(resolve, "image/png"));
        if (!png || png.size > 8388608) throw Error();
        const response = await fetch(config.url, {
          method: "POST", mode: "same-origin", redirect: "error", cache: "no-store",
          headers: {"Content-Type": "image/png", "X-SoilVision-CSRF": config.token},
          signal: controller.signal, body: png
        });
        if ([429, 503].includes(response.status)) {
          result.textContent = config.busy;
          return;
        }
        if (!response.ok) throw Error();
        const data = await response.json();
        if (data.status === "insufficient_soil_pixels") {
          result.textContent = config.empty;
        } else {
          const lab = data.lab ? data.lab.map(n => n.toFixed(2)).join(", ") : "—";
          result.textContent = [data.status === "ok" ? config.ok : config.review,
            "CIE Lab " + lab, "Munsell " + (data.munsell || config.none)].join(" · ");
        }
        send.hidden = true;
      } catch {
        result.textContent = config.error;
      } finally {
        send.disabled = false;
      }
    };
  }

  function attach(img) {
    const parent = img.closest("figure.thumb, .popup-photo");
    if (!parent || parent.querySelector("[data-soilvision]")) return;
    const action = button(config.action, "btn-outline-success mt-2");
    action.dataset.soilvision = "1";
    action.onclick = event => { event.stopPropagation(); preview(img); };
    parent.append(action);
  }
  function scan(node) {
    if (node.nodeType !== 1) return;
    if (node.matches(selector)) attach(node);
    node.querySelectorAll(selector).forEach(attach);
  }
  scan(document.body);
  new MutationObserver(records => records.forEach(record => record.addedNodes.forEach(scan)))
    .observe(document.body, {subtree: true, childList: true});
})();
