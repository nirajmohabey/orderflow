function startPortfolioDemoMetrics() {
  const receiver = "https://portfolio-niraj-mohabeys-projects.vercel.app";
  const path = location.pathname;
  if (
    location.origin !== "https://orderflow-hazel.vercel.app" ||
    (path !== "/" && path !== "/lakehouse") ||
    navigator.doNotTrack === "1" ||
    ("globalPrivacyControl" in navigator &&
      navigator.globalPrivacyControl === true)
  )
    return;
  let clientId: string | null;
  try {
    const excluded = "portfolio.analytics.excluded";
    if (location.hash === "#analytics-excluded")
      sessionStorage.setItem(excluded, "1");
    if (
      localStorage.getItem(excluded) === "1" ||
      sessionStorage.getItem(excluded) === "1"
    )
      return;
    clientId = localStorage.getItem("portfolio.demo.client");
    if (!clientId || !/^[a-f0-9-]{36}$/.test(clientId)) {
      clientId = crypto.randomUUID();
      localStorage.setItem("portfolio.demo.client", clientId);
    }
  } catch {
    return;
  }

  const frame = document.createElement("iframe");
  // A zero-height viewport can trigger an automatic scroll event on load.
  frame.width = frame.height = "1";
  frame.style.cssText =
    "position:fixed;top:0;left:0;border:0;visibility:hidden;pointer-events:none";
  frame.tabIndex = -1;
  frame.ariaHidden = "true";
  frame.title = "Anonymous demo statistics";
  frame.referrerPolicy = "no-referrer";
  frame.src = receiver + "/demo-metrics.html";
  const pending: string[] = [];
  let ready = false;
  function sendAction(action: string) {
    frame.contentWindow?.postMessage(
      { channel: "portfolio-demo-v1", type: "action", action },
      receiver,
    );
  }
  frame.addEventListener(
    "load",
    () => {
      frame.contentWindow?.postMessage(
        {
          channel: "portfolio-demo-v1",
          type: "open",
          path,
          clientId,
          fromPortfolio: document.referrer.startsWith(receiver + "/"),
          internal: document.referrer.startsWith(location.origin + "/"),
        },
        receiver,
      );
      ready = true;
      pending.splice(0).forEach(sendAction);
    },
    { once: true },
  );
  document.body.appendChild(frame);
  return (action: string) => {
    if (ready) sendAction(action);
    else if (pending.length < 20) pending.push(action);
  };
}

// One receiver per document, independent of React mounts and re-renders.
export const recordDemoAction = startPortfolioDemoMetrics();
