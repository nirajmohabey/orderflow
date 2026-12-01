import React from "react";
import { createRoot } from "react-dom/client";
import App from "./App";
import "./style.css";
createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <App />
  </React.StrictMode>,
);

function startPortfolioDemoMetrics() {
  const receiver = "https://portfolio-niraj-mohabeys-projects.vercel.app";
  if (
    location.origin !== "https://orderflow-hazel.vercel.app" ||
    navigator.doNotTrack === "1" ||
    ("globalPrivacyControl" in navigator &&
      navigator.globalPrivacyControl === true)
  )
    return;
  let clientId: string | null;
  try {
    if (localStorage.getItem("portfolio.analytics.excluded") === "1") return;
    clientId = localStorage.getItem("portfolio.demo.client");
    if (!clientId || !/^[a-f0-9-]{36}$/.test(clientId)) {
      clientId = crypto.randomUUID();
      localStorage.setItem("portfolio.demo.client", clientId);
    }
  } catch {
    return;
  }

  const frame = document.createElement("iframe");
  frame.hidden = true;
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
          clientId,
          fromPortfolio: document.referrer.startsWith(receiver + "/"),
        },
        receiver,
      );
      ready = true;
      pending.splice(0).forEach(sendAction);
    },
    { once: true },
  );
  function record(event: MouseEvent) {
    if (!(event.target instanceof Element)) return;
    const control = event.target.closest("button, a");
    if (!(control instanceof HTMLElement)) return;
    const targets: Record<string, string> = {
      Overview: "overview",
      "Current orders": "orders",
      "Products & history": "products",
      "Event inbox": "events",
      Quarantines: "quarantines",
      "Runs & reports": "reports",
      "Inventory diff": "inventory",
      "Open inbox": "events",
      "Inspect current orders": "orders",
      "Reports & checks": "reports",
    };
    const label = control.textContent?.trim() || "";
    if (!Object.prototype.hasOwnProperty.call(targets, label)) return;
    const action = targets[label];
    if (ready) sendAction(action);
    else if (pending.length < 20) pending.push(action);
  }
  document.addEventListener("click", record, true);
  document.body.appendChild(frame);
  return () => {
    document.removeEventListener("click", record, true);
    frame.remove();
  };
}

startPortfolioDemoMetrics();
