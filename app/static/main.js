"use strict";
const $ = (id) => document.getElementById(id);
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => "&#" + c.charCodeAt(0) + ";");
const names = {
    amazon: "Amazon",
    walmart: "Walmart",
    tiktok_shop: "TikTok Shop",
    high: "Cao",
    medium: "Vừa",
    low: "Thấp",
};
const nameOf = (s) => names[s] || String(s).replaceAll("_", " ");
const num = (n, d = 0) => Number(n).toLocaleString("vi-VN", { maximumFractionDigits: d });
const money = (n, c) => num(n, c === "USD" ? 2 : 0) + (c === "USD" ? " $" : " ₫");
const pct = (n) => num(n * 100, 2) + "%";
const day = (s) => s.slice(0, 10).split("-").reverse().join("/");
const options = (data, all = true) =>
    (all ? '<option value="">Tất cả</option>' : "") +
    data.map((x) => `<option value="${esc(x)}">${esc(nameOf(x))}</option>`).join("");
const table = (heads, rows) =>
    `<div class="scroll"><table><thead><tr>${heads.map((h) => `<th>${esc(h)}</th>`).join("")}</tr></thead><tbody>${rows.map((r) => `<tr>${r.map((c) => `<td>${c}</td>`).join("")}</tr>`).join("")}</tbody></table></div>`;
const card = (label, value, note) =>
    `<article><small>${esc(label)}</small><strong>${esc(value)}</strong><p>${esc(note)}</p></article>`;
let run = "",
    meta,
    summary,
    selected,
    currency,
    tab = 0,
    page = 1,
    params = {},
    draw = 0;
const charts = {};
async function api(path, params = {}, body) {
    const url =
        "/api/v1/" +
        path +
        "?" +
        new URLSearchParams({ ...(!body && run ? { run_id: run } : {}), ...params });
    const response = await fetch(
        url,
        body
            ? {
                  method: "POST",
                  headers: { "Content-Type": "application/json" },
                  body: JSON.stringify(body),
              }
            : {},
    );
    if (!response.ok)
        throw Error(
            response.status === 409
                ? "Dữ liệu rủi ro đang cập nhật."
                : response.status === 422
                  ? "Kiểm tra lại bộ lọc và chọn một loại tiền khi xếp theo giá trị."
                  : "Chưa thể tải dữ liệu. Vui lòng thử lại.",
        );
    return response.json();
}
function start(fn) {
    $("message").textContent = "";
    Promise.resolve()
        .then(fn)
        .catch((e) => ($("message").textContent = e.message));
}
function plot(id, labels, series, percent = false) {
    charts[id]?.destroy();
    const data = series.map(([label, values, color], i) => ({
        label,
        data: values,
        borderColor: color,
        backgroundColor: color + "13",
        pointBackgroundColor: color,
        pointRadius: percent ? 3 : 2,
        borderWidth: 2.5,
        tension: percent ? 0 : 0.24,
        fill: !i && !percent,
    }));
    charts[id] = new Chart($(id), {
        type: "line",
        data: { labels, datasets: data },
        options: {
            animation: false,
            responsive: true,
            maintainAspectRatio: false,
            interaction: { mode: "index", intersect: false },
            plugins: {
                legend: {
                    position: "bottom",
                    labels: { usePointStyle: true, boxHeight: 7, padding: 20 },
                },
            },
            scales: {
                x: { grid: { display: false }, ticks: { maxTicksLimit: 10, maxRotation: 0 } },
                y: {
                    beginAtZero: true,
                    grid: { color: "#edf2f3" },
                    ticks: {
                        callback: (v) =>
                            percent
                                ? pct(v)
                                : Intl.NumberFormat("en", { notation: "compact" }).format(v),
                    },
                },
            },
        },
    });
}
function tower() {
    const filtered = (k) => summary[k].filter((r) => r.currency === currency);
    const t = filtered("total")[0],
        cash = (n) => money(n, currency);
    $("period").textContent = day(meta.start) + " – " + day(meta.day);
    $("currencies").innerHTML = summary.total
        .map(
            (r) =>
                `<button class="${currency === r.currency ? "active" : ""}">${esc(r.currency)}</button>`,
        )
        .join("");
    $("currencies").onclick = (e) => {
        if (e.target.tagName === "BUTTON") {
            currency = e.target.textContent;
            tower();
        }
    };
    $("cards").innerHTML =
        card("Doanh thu sau hoàn", cash(t.net), "Trong kỳ quan sát") +
        card("Doanh thu đơn", cash(t.sales), num(t.orders) + " đơn hàng") +
        card("Đã hoàn tiền", cash(t.refund), "Theo ngày phát sinh") +
        card(
            "Tỷ lệ hoàn 14 ngày",
            t.mature ? pct(t.returned / t.mature) : "—",
            num(t.returned) + " / " + num(t.mature) + " đơn đủ 14 ngày",
        );
    const series = filtered("day");
    $("unit").textContent = currency + " · UTC";
    plot(
        "trend",
        series.map((r) => day(r.day).slice(0, 5)),
        [
            ["Doanh thu đơn", series.map((r) => r.sales), "#0b9384"],
            ["Tiền hoàn", series.map((r) => r.refund), "#ee915f"],
        ],
    );
    $("channels").innerHTML = filtered("channel")
        .sort((a, b) => b.sales - a.sales)
        .map(
            (r) =>
                `<div class="bar"><b>${esc(nameOf(r.channel))}</b><span>${cash(r.sales)}</span></div><div class="track"><div style="width:${(100 * r.sales) / (t.sales || 1)}%"></div></div>`,
        )
        .join("");
    const dim = $("dimension").value;
    $("breakdown").innerHTML = table(
        [
            $("dimension").selectedOptions[0].text,
            "Đơn hàng",
            "Doanh thu",
            "Đã hoàn",
            "Sau hoàn",
            "Hoàn / đủ 14 ngày",
        ],
        filtered(dim).map((r) => [
            dim === "day" ? day(r.day) : esc(nameOf(r[dim])),
            num(r.orders),
            cash(r.sales),
            cash(r.refund),
            cash(r.net),
            r.returned + " / " + r.mature,
        ]),
    );
}
const guard = "risk-guard/orders";
async function queue(seq) {
    const q = await api(guard, { ...params, page, size: 10 });
    if (seq !== draw) return;
    $("counts").innerHTML =
        card("Đơn đang mở", num(q.matched), "Khớp bộ lọc") +
        card("Đơn ưu tiên", num(q.selected), "Theo năng lực xử lý") +
        Object.entries(q.totals)
            .map(([c, t]) => card("Giá trị kỳ vọng · " + c, money(t, c), "Trong nhóm ưu tiên"))
            .join("");
    $("list").innerHTML = q.items.length
        ? table(
              [
                  "Đơn hàng",
                  "Kênh",
                  "Ngày đặt",
                  "Hạn 14 ngày",
                  "Còn lại",
                  "Điểm lúc đặt",
                  "Rủi ro",
                  "Kỳ vọng",
              ],
              q.items.map((r, i) => [
                  `<button data-row="${i}">#${esc(r.order_id.slice(-11))}</button>`,
                  esc(nameOf(r.channel)),
                  day(r.order_ts),
                  day(r.due),
                  num(r.hours_left, 1) + " giờ",
                  pct(r.risk_score),
                  `<span class="pill ${esc(r.risk_tier)}">${esc(nameOf(r.risk_tier))}</span>`,
                  money(r.expected_refund_amount, r.currency),
              ]),
          )
        : "<p>Không có đơn phù hợp.</p>";
    $("list").onclick = (e) => {
        if (e.target.dataset.row) start(() => detail(q.items[e.target.dataset.row], seq));
    };
    $("prev").disabled = page <= 1;
    $("next").disabled = page * 10 >= q.selected;
    $("page").textContent = page + " / " + Math.max(1, Math.ceil(q.selected / 10));
}
const actions = {
    review_order: "Kiểm tra lại đơn và xác nhận kích cỡ nếu phù hợp",
    standard_fulfillment: "Xử lý theo quy trình thông thường",
    check_product_quality: "Kiểm tra chất lượng sản phẩm trước khi gửi",
};
const reason = (r) => esc(r.code.toLowerCase().replaceAll("_", " "));
const loadOrder = (r) =>
    api(guard + "/" + encodeURIComponent(r.channel) + "/" + encodeURIComponent(r.order_id));
async function detail(row, seq) {
    const o = await loadOrder(row);
    if (seq !== draw) return;
    selected = o;
    $("order").innerHTML =
        `<small>${esc(nameOf(o.channel))} · ${day(o.order_ts)}</small><h2>${esc(o.order_id)}</h2><strong>${pct(o.risk_score)} · ${esc(nameOf(o.risk_tier))}</strong>
  <p>${esc(actions[o.recommended_action] || o.recommended_action)}</p><button class="primary" id="what">Thử thay đổi đơn →</button><h3>Đóng góp dương</h3>
  ${table(
      ["Yếu tố", "Giá trị", "Đóng góp thô"],
      o.contributions.reasons.map((r) => [reason(r), esc(r.value), num(r.raw_contribution, 3)]),
  )}
  <p>Feature D−1 · ${day(o.feature_as_of_date)} · v${esc(o._model_version)}</p>
  ${table(
      ["Feature", "Giá trị"],
      Object.entries(o.features).map(([k, v]) => [esc(k), esc(v)]),
  )}`;
    $("what").onclick = () => {
        $("drawer").close();
        start(() => show(2));
    };
    $("drawer").showModal();
}
async function proof(seq) {
    if (!selected) {
        const row = (await api(guard, { k: 1 })).items[0];
        const order = row ? await loadOrder(row) : null;
        if (seq !== draw) return;
        selected = order;
    }
    const o = selected;
    $("snap").textContent = "Kiểm tra metadata của hai bảng đã chọn.";
    $("sim").innerHTML =
        "<h2>Mô phỏng đơn hàng</h2><p>Chưa có đơn hoặc model phù hợp. Bạn vẫn xem được kết quả đã lưu.</p>";
    if (o && meta.simulation) {
        const rate = o.gross_amount ? (100 * o.discount_amount) / o.gross_amount : 0;
        $("sim").innerHTML =
            `<div class="bar"><h2>Mô phỏng đơn hàng</h2><small>${esc(o.order_id)} · ${esc(nameOf(o.channel))}</small></div>
    <p>Đơn cũ dùng lịch sử ${day(o.feature_as_of_date)}. Đơn mới dùng lịch sử ${day(meta.day)} và cùng đơn giá. Chọn đơn khác trong Return Risk Guard.</p>
    <form id="scenario"><label>Thời điểm<select name="when"><option value="old">Lúc đặt đơn</option><option value="new">Đơn mới ngày D+1</option></select></label><label>Số lượng<input type="number" required min="1" max="999" value="${o.total_qty}" name="qty"></label>
    <label>Giảm giá (%)<input type="number" required min="0" max="100" step="any" name="discount" value="${+rate.toFixed(6)}"></label>
    <button class="primary">Tính lại điểm</button><div id="result">Điểm ban đầu · ${pct(+o.contributions.probability)}</div></form>`;
        $("scenario").onsubmit = (e) => {
            e.preventDefault();
            const f = new FormData(e.target);
            start(async () => {
                const r = await api(
                    "risk-guard/simulate",
                    {},
                    {
                        run_id: run,
                        channel: o.channel,
                        order_id: o.order_id,
                        next_day: f.get("when") === "new",
                        qty: +f.get("qty"),
                        discount: +f.get("discount") / 100,
                    },
                );
                if (seq !== draw) return;
                $("result").innerHTML =
                    `${pct(+o.contributions.probability)} → <b class="accent">${pct(r.probability)}</b> · ${money(r.net_amount, o.currency)} · v${esc(r.version)} · D−1 ${day(r.feature_day)}<p>${r.reasons.map(reason).join(" · ")}</p>`;
            });
        };
    }
    $("inspect").onclick = async () => {
        $("snap").textContent = "Đang kiểm tra…";
        try {
            const data = await api("lakehouse/snapshots");
            if (seq === draw)
                $("snap").innerHTML = table(
                    ["Bảng", "Snapshot", "Thời điểm", "Thao tác"],
                    Object.entries(data).flatMap(([k, rs]) =>
                        rs.map((r) => [esc(k), esc(r.id), esc(r.committed_at), esc(r.operation)]),
                    ),
                );
        } catch {
            if (seq === draw)
                $("snap").textContent =
                    "Trino chưa sẵn sàng. Snapshot đã lưu vẫn hiển thị ở đầu trang.";
        }
    };
    const report = await api("ablation/report");
    if (seq !== draw) return;
    const results = report.results;
    $("seed").textContent =
        "Seed " +
        report.seed +
        " · Test ngày " +
        report.splits.test.slice(0, 2).join("–") +
        " · E3 và E4 là đối chứng sai lệch";
    $("metrics").innerHTML = table(
        ["Thí nghiệm", "ROC-AUC", "PR-AUC", "Brier", "Lift"],
        Object.keys(results)
            .filter((k) => /^E[0-5]$/.test(k))
            .sort()
            .map((k) => [
                k +
                    [
                        " · Quy tắc",
                        " · Đơn hàng",
                        " · D−1",
                        " · Nhãn non",
                        " · Rò rỉ",
                        " · Hiệu chuẩn",
                    ][+k[1]],
                ...[
                    results[k].roc_auc,
                    results[k].pr_auc,
                    results[k].brier,
                    results[k].ranking.lift,
                ].map((n) => (n == null ? "—" : num(n, 3))),
            ]),
    );
    const points = results.E5.curve.filter((x) => x.n);
    plot(
        "curve",
        points.map((x) => pct(x.p)),
        [
            ["Thực tế", points.map((x) => x.observed), "#0b9384"],
            ["Dự đoán", points.map((x) => x.p), "#ee915f"],
        ],
        true,
    );
}
async function show(index) {
    const seq = ++draw;
    tab = index;
    $("title").textContent = [
        "Tổng quan kinh doanh",
        "Ưu tiên kiểm tra đơn",
        "Mô phỏng và kiểm chứng",
    ][index];
    document
        .querySelectorAll("nav button")
        .forEach((b, i) => b.classList.toggle("active", i === index));
    for (const id of ["tower", "guard", "proof"]) $(id).hidden = true;
    if (!meta || !summary) return;
    if (index && !meta.risk) {
        $("message").textContent =
            "Dataset này chưa có dự đoán khớp kỳ dữ liệu. Bạn có thể xem Control Tower.";
        return;
    }
    if (!index) {
        $("tower").hidden = false;
        tower();
    }
    if (index === 1) {
        await queue(seq);
        if (seq === draw) $("guard").hidden = false;
    }
    if (index === 2) {
        $("metrics").replaceChildren();
        $("proof").hidden = false;
        await proof(seq);
    }
}
async function load() {
    const seq = ++draw;
    run = $("run").value;
    selected = null;
    page = 1;
    params = {};
    meta = null;
    summary = null;
    $("filters").reset();
    $("source").replaceChildren();
    $("meta").textContent = "Đang tải…";
    for (const id of ["tower", "guard", "proof"]) $(id).hidden = true;
    const [p, s] = await Promise.all([api("provenance"), api("control-tower/summary")]);
    if (seq !== draw) return;
    meta = p;
    summary = s;
    currency = s.total[0]?.currency;
    const r = p.risk;
    $("meta").textContent =
        "Chốt " +
        day(p.day) +
        " UTC   ·   " +
        (r
            ? `${p.scope === "active" ? "Đã phát hành" : "Thử nghiệm"} v${r.version}   ·   DP3 ${r.dp3.slice(0, 10)}   ·   Snapshot ${r.snapshot}`
            : "Chưa có dự đoán");
    $("source").textContent = JSON.stringify(meta, null, 2);
    for (const dim of ["channel", "category"])
        $("filters").elements[dim].innerHTML = options([
            ...new Set(s[dim].map((t) => t[dim]).filter(Boolean)),
        ]);
    await show(tab);
}
$("dimension").onchange = tower;
$("filters").onsubmit = (e) => {
    e.preventDefault();
    params = Object.fromEntries(new FormData(e.target));
    if (params.sort === "exposure" && !params.currency) {
        $("message").textContent = "Chọn USD hoặc VND khi xếp theo giá trị.";
        return;
    }
    page = 1;
    start(() => show(1));
};
$("close").onclick = () => $("drawer").close();
$("prev").onclick = () => {
    page--;
    start(() => show(1));
};
$("next").onclick = () => {
    page++;
    start(() => show(1));
};
$("run").onchange = () => start(load);
document
    .querySelectorAll("nav button")
    .forEach((b) => (b.onclick = () => start(() => show(+b.dataset.tab))));
start(async () => {
    const datasets = await api("provenance");
    for (const d of datasets.sort((a, b) => Number(b.risk) - Number(a.risk)))
        $("run").add(new Option((d.risk ? "ML · " : "Batch · ") + d.run_id, d.run_id));
    await load();
    const health = await (await fetch("/healthz")).json();
    $("status").textContent = "●  Warehouse   ·   Trino " + (health.trino ? "online" : "offline");
});
