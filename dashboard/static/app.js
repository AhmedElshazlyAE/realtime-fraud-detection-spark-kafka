/* FraudOps Live — Real-Time SSE Client, Chart.js Telemetry & Analyst Actions */
(() => {
  const PLAYBOOK_SPECS = [
    {
      code: "AUTO_BLOCK_AND_LOCK_ACCOUNT",
      label: "Auto-block & lock account",
      pill: "pill-critical",
      trigger: "Fraud prob >= 98.5% or (Flagged + >=2 failed logins + new device)",
      response: "Auto-decline payment, revoke active sessions, alert fraud desk & customer",
    },
    {
      code: "BLOCK_AND_GEO_VERIFY",
      label: "Block & geo-verify",
      pill: "pill-high",
      trigger: "Flagged fraud + international origin or distance >= 150 km",
      response: "Decline cross-border charge; send out-of-band SMS/app travel confirmation",
    },
    {
      code: "HOLD_AND_STEP_UP_MFA",
      label: "Hold & step-up MFA",
      pill: "pill-high",
      trigger: "Flagged fraud (>= frozen threshold 0.9513) with domestic profile",
      response: "Place temporary hold; require biometric or OTP verification + velocity cap",
    },
    {
      code: "SOFT_MONITOR_AND_LOG",
      label: "Soft monitor & log",
      pill: "pill-medium",
      trigger: "Elevated risk score (70% - threshold)",
      response: "Approve transaction under 24-hour elevated velocity monitoring",
    },
    {
      code: "APPROVE",
      label: "Approve",
      pill: "pill-low",
      trigger: "Low risk score (< 70%)",
      response: "Cleared automatically — standard behavioral profile",
    },
  ];

  const ACTION_META = Object.fromEntries(PLAYBOOK_SPECS.map((p) => [p.code, p]));
  let activeFilter = "ALL";
  let lastSnapshot = null;

  const fmtInt = (n) => Number(n || 0).toLocaleString("en-US");
  const fmtUsd = (n) =>
    "$" + Number(n || 0).toLocaleString("en-US", { maximumFractionDigits: 0 });
  const fmtUsdExact = (n) =>
    "$" + Number(n || 0).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });

  const cssVar = (name) =>
    getComputedStyle(document.documentElement).getPropertyValue(name).trim();

  // Initialize Chart.js charts once DOM & script are ready
  let tsChart, channelChart, countryChart, actionsChart;

  function initCharts() {
    const primary = cssVar("--accent-primary");
    const danger = cssVar("--accent-danger");
    const warn = cssVar("--accent-warn");
    const ok = cssVar("--accent-ok");
    const info = cssVar("--accent-info");
    const gridColor = cssVar("--border-hairline");

    tsChart = new Chart(document.getElementById("chart-timeseries"), {
      type: "line",
      data: {
        labels: [],
        datasets: [
          {
            label: "Total transactions / 5s",
            data: [],
            borderColor: primary,
            backgroundColor: "rgba(15, 76, 129, 0.08)",
            fill: true,
            tension: 0.25,
            pointRadius: 2,
          },
          {
            label: "Fraud alerts / 5s",
            data: [],
            borderColor: danger,
            backgroundColor: "rgba(180, 35, 24, 0.14)",
            fill: true,
            tension: 0.25,
            pointRadius: 3,
          },
        ],
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        animation: false,
        interaction: { mode: "index", intersect: false },
        scales: {
          x: { grid: { display: false } },
          y: { beginAtZero: true, grid: { color: gridColor } },
        },
        plugins: { legend: { position: "top", align: "end" } },
      },
    });

    channelChart = new Chart(document.getElementById("chart-channel"), {
      type: "bar",
      data: { labels: [], datasets: [{ label: "Fraud rate (%)", data: [], backgroundColor: primary, borderRadius: 4 }] },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        animation: false,
        scales: { y: { beginAtZero: true, grid: { color: gridColor } }, x: { grid: { display: false } } },
        plugins: { legend: { display: false } },
      },
    });

    countryChart = new Chart(document.getElementById("chart-country"), {
      type: "bar",
      data: { labels: [], datasets: [{ label: "Blocked USD", data: [], backgroundColor: danger, borderRadius: 4 }] },
      options: {
        indexAxis: "y",
        responsive: true,
        maintainAspectRatio: false,
        animation: false,
        scales: { x: { beginAtZero: true, grid: { color: gridColor } }, y: { grid: { display: false } } },
        plugins: { legend: { display: false } },
      },
    });

    actionsChart = new Chart(document.getElementById("chart-actions"), {
      type: "doughnut",
      data: {
        labels: [],
        datasets: [{ data: [], backgroundColor: [danger, warn, info, ok, primary], borderWidth: 1 }],
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        animation: false,
        plugins: { legend: { position: "right", labels: { boxWidth: 12, font: { size: 11 } } } },
      },
    });
  }

  function renderSnapshot(data) {
    lastSnapshot = data;
    const k = data.kpis;
    document.getElementById("clock-readout").textContent = data.server_time;
    document.getElementById("kpi-total").textContent = fmtInt(k.total_tx);
    document.getElementById("kpi-tps").textContent = `${k.tps.toFixed(1)} tx/s (60s avg)`;
    document.getElementById("kpi-fraud").textContent = fmtInt(k.fraud_tx);
    document.getElementById("kpi-rate").textContent = `${k.fraud_rate.toFixed(2)}% live alert rate`;
    document.getElementById("kpi-blocked").textContent = fmtUsd(k.blocked_volume);
    document.getElementById("kpi-volume").textContent = `of ${fmtUsd(k.total_volume)} total volume`;
    document.getElementById("kpi-open").textContent = fmtInt(k.open_alerts);
    document.getElementById("kpi-model-meta").textContent =
      `${data.model.model_name} (th=${Number(data.model.decision_threshold).toFixed(4)})`;
    document.getElementById("kpi-live-pr").textContent =
      k.fraud_tx > 0 ? `${k.live_precision.toFixed(1)}% / ${k.live_recall.toFixed(1)}%` : "--% / --%";

    // Update charts
    tsChart.data.labels = data.timeseries.map((d) => d.bucket);
    tsChart.data.datasets[0].data = data.timeseries.map((d) => d.total);
    tsChart.data.datasets[1].data = data.timeseries.map((d) => d.fraud);
    tsChart.update("none");

    channelChart.data.labels = data.by_channel.map((d) => d.channel);
    channelChart.data.datasets[0].data = data.by_channel.map((d) => d.fraud_rate);
    channelChart.update("none");

    countryChart.data.labels = data.by_country.map((d) => d.country);
    countryChart.data.datasets[0].data = data.by_country.map((d) => d.blocked_amt);
    countryChart.update("none");

    const actionOrder = data.by_action.filter((d) => d.action !== "APPROVE");
    const chartActions = actionOrder.length > 0 ? actionOrder : data.by_action;
    actionsChart.data.labels = chartActions.map((d) => (ACTION_META[d.action]?.label || d.action));
    actionsChart.data.datasets[0].data = chartActions.map((d) => d.count);
    actionsChart.update("none");

    // Playbook summary table
    const countsByAction = Object.fromEntries(data.by_action.map((a) => [a.action, a]));
    const playbookHtml = PLAYBOOK_SPECS.map((spec) => {
      const stat = countsByAction[spec.code] || { count: 0, volume: 0 };
      return `
        <tr>
          <td><span class="pill ${spec.pill}">${spec.label}</span></td>
          <td>${spec.trigger}</td>
          <td>${spec.response}</td>
          <td class="num">${fmtInt(stat.count)}</td>
          <td class="num">${fmtUsdExact(stat.volume)}</td>
        </tr>
      `;
    }).join("");
    document.getElementById("playbook-body").innerHTML = playbookHtml;

    renderAlertsTable(data.alerts);
  }

  function renderAlertsTable(alerts) {
    const filtered = activeFilter === "ALL" ? alerts : alerts.filter((a) => a.status === activeFilter);
    const tbody = document.getElementById("alerts-body");
    if (!filtered.length) {
      tbody.innerHTML = `<tr><td colspan="8" class="empty-cell">No alerts match filter "${activeFilter}".</td></tr>`;
      return;
    }
    tbody.innerHTML = filtered
      .map((a) => {
        const meta = ACTION_META[a.corrective_action] || { label: a.corrective_action, pill: "pill-high" };
        const reasons = (a.risk_reasons || [])
          .slice(0, 4)
          .map((r) => `<span class="reason-tag">${r}</span>`)
          .join("");
        const statusPill =
          a.status === "CONFIRMED_FRAUD"
            ? `<span class="pill pill-critical">Confirmed fraud</span>`
            : a.status === "FALSE_POSITIVE"
            ? `<span class="pill pill-low">Marked safe</span>`
            : `<div class="row-actions">
                 <button type="button" class="btn-mini btn-mini-block" data-tx="${a.transaction_id}" data-status="CONFIRMED_FRAUD">Confirm block</button>
                 <button type="button" class="btn-mini btn-mini-safe" data-tx="${a.transaction_id}" data-status="FALSE_POSITIVE">Mark safe</button>
               </div>`;
        return `
          <tr>
            <td class="mono-readout">${a.processed_at}</td>
            <td class="mono-readout">${a.transaction_id}</td>
            <td><strong>${a.transaction_type}</strong> / ${a.country}<br/><span class="panel-note">${a.merchant_category}</span></td>
            <td class="num">${fmtUsdExact(a.amount)}<br/><span class="panel-note">${a.amount_ratio.toFixed(1)}x avg</span></td>
            <td class="num"><strong>${(a.fraud_probability * 100).toFixed(2)}%</strong></td>
            <td><div class="reasons-list">${reasons || '<span class="reason-tag">Multi-feature anomaly</span>'}</div></td>
            <td><span class="pill ${meta.pill}">${meta.label}</span></td>
            <td>${statusPill}</td>
          </tr>
        `;
      })
      .join("");
  }

  async function resolveAlert(txId, status) {
    try {
      const res = await fetch(`/api/alerts/${txId}/resolve`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ status }),
      });
      if (res.ok) {
        setToast(`Alert ${txId} updated -> ${status}`);
      }
    } catch (err) {
      setToast(`Failed to update alert: ${err.message}`);
    }
  }

  function setToast(msg) {
    const el = document.getElementById("toast-msg");
    el.textContent = msg;
    window.clearTimeout(el._timer);
    el._timer = window.setTimeout(() => {
      el.textContent = "";
    }, 4000);
  }

  function connectStream() {
    const badge = document.getElementById("stream-state");
    const es = new EventSource("/api/stream");
    es.onopen = () => {
      badge.textContent = "Live stream connected";
      badge.className = "stream-badge live";
    };
    es.onmessage = (evt) => {
      const payload = JSON.parse(evt.data);
      if (payload.error) {
        badge.textContent = "Stream reconnecting";
        badge.className = "stream-badge error";
        return;
      }
      renderSnapshot(payload);
    };
    es.onerror = () => {
      badge.textContent = "Reconnecting to stream";
      badge.className = "stream-badge error";
    };
  }

  window.addEventListener("DOMContentLoaded", () => {
    initCharts();
    connectStream();

    document.querySelectorAll(".filter-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        document.querySelectorAll(".filter-btn").forEach((b) => b.classList.remove("active"));
        btn.classList.add("active");
        activeFilter = btn.dataset.filter;
        if (lastSnapshot) renderAlertsTable(lastSnapshot.alerts);
      });
    });

    document.getElementById("alerts-body").addEventListener("click", (evt) => {
      const btn = evt.target.closest("button[data-tx]");
      if (!btn) return;
      resolveAlert(btn.dataset.tx, btn.dataset.status);
    });

    document.getElementById("btn-burst").addEventListener("click", async (evt) => {
      const btn = evt.currentTarget;
      btn.disabled = true;
      try {
        const res = await fetch("/api/simulate-burst?count=12", { method: "POST" });
        const body = await res.json();
        setToast(`Injected ${body.injected} attack transactions into Kafka — watch Spark score them live`);
      } catch (err) {
        setToast(`Attack simulation failed: ${err.message}`);
      } finally {
        window.setTimeout(() => {
          btn.disabled = false;
        }, 2500);
      }
    });
  });
})();
