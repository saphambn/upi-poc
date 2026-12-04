#!/usr/bin/env python3
"""Sinh dashboard Grafana (JSON) cho PoC multi-DC trên SJC3.

Chạy:  python3 generate.py      -> ghi *.json cạnh file này.
Metric và label lấy theo Prometheus do role monitoring cấu hình (job: pu, lag_probe, loadgen, urcs, node,
keydb, kafka, zookeeper, haproxy, envoy, wan_icmp, wan_tcp_keydb; label site, vm; blackbox: src, dst).
Mọi dashboard dùng biến datasource ${ds}, nên import qua UI hay provisioning đều không cần sửa uid.
"""
import json
import pathlib

OUT = pathlib.Path(__file__).resolve().parent
DS = {"type": "prometheus", "uid": "${ds}"}
TAGS = ["upi-poc", "sjc3"]


class Layout:
    """Xếp panel theo hàng 24 cột."""

    def __init__(self):
        self.x = 0
        self.y = 0
        self.row_h = 0
        self.next_id = 1

    def place(self, w, h):
        if self.x + w > 24:
            self.x = 0
            self.y += self.row_h
            self.row_h = 0
        pos = {"x": self.x, "y": self.y, "w": w, "h": h}
        self.x += w
        self.row_h = max(self.row_h, h)
        return pos

    def newline(self):
        if self.x:
            self.x = 0
            self.y += self.row_h
            self.row_h = 0

    def pid(self):
        self.next_id += 1
        return self.next_id - 1


def target(expr, legend="", ref="A", instant=False, fmt=None):
    t = {"datasource": DS, "expr": expr, "legendFormat": legend or "__auto", "refId": ref, "range": not instant, "instant": instant}
    if fmt:
        t["format"] = fmt
    return t


def targets(exprs):
    refs = "ABCDEFGHIJ"
    return [target(e, l, refs[i]) for i, (e, l) in enumerate(exprs)]


def thresholds(steps):
    return {"mode": "absolute", "steps": [{"color": c, "value": v} for v, c in steps]}


def timeseries(L, title, exprs, unit="short", w=12, h=8, desc="", stack=False, minv=None, maxv=None,
               legend_calcs=("mean", "max", "lastNotNull"), draw="line", overrides=None, decimals=None):
    defaults = {
        "unit": unit,
        "custom": {
            "drawStyle": draw, "lineWidth": 1, "fillOpacity": 10 if not stack else 40, "showPoints": "never",
            "spanNulls": True, "stacking": {"mode": "normal" if stack else "none", "group": "A"},
            "axisSoftMin": 0,
        },
        "color": {"mode": "palette-classic"},
    }
    if minv is not None:
        defaults["min"] = minv
    if maxv is not None:
        defaults["max"] = maxv
    if decimals is not None:
        defaults["decimals"] = decimals
    return {
        "id": L.pid(), "type": "timeseries", "title": title, "description": desc, "datasource": DS,
        "gridPos": L.place(w, h), "targets": targets(exprs),
        "fieldConfig": {"defaults": defaults, "overrides": overrides or []},
        "options": {
            "legend": {"displayMode": "table", "placement": "bottom", "calcs": list(legend_calcs), "showLegend": True},
            "tooltip": {"mode": "multi", "sort": "desc"},
        },
    }


def stat(L, title, expr, unit="short", w=4, h=4, steps=None, desc="", decimals=None, legend="", text_mode="auto",
         color_mode="background", graph=True, mappings=None):
    defaults = {"unit": unit, "thresholds": thresholds(steps or [(None, "green")]), "color": {"mode": "thresholds"}}
    if decimals is not None:
        defaults["decimals"] = decimals
    if mappings:
        defaults["mappings"] = mappings
    return {
        "id": L.pid(), "type": "stat", "title": title, "description": desc, "datasource": DS,
        "gridPos": L.place(w, h), "targets": [target(expr, legend)],
        "fieldConfig": {"defaults": defaults, "overrides": []},
        "options": {
            "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
            "colorMode": color_mode, "graphMode": "area" if graph else "none", "textMode": text_mode,
            "justifyMode": "auto", "orientation": "auto",
        },
    }


def state_timeline(L, title, exprs, w=24, h=8, desc="", mappings=None, steps=None):
    return {
        "id": L.pid(), "type": "state-timeline", "title": title, "description": desc, "datasource": DS,
        "gridPos": L.place(w, h), "targets": targets(exprs),
        "fieldConfig": {"defaults": {
            "color": {"mode": "thresholds"},
            "thresholds": thresholds(steps or [(None, "red"), (1, "green")]),
            "mappings": mappings or [],
            "custom": {"fillOpacity": 80, "lineWidth": 0},
        }, "overrides": []},
        "options": {"showValue": "never", "rowHeight": 0.85, "mergeValues": True, "alignValue": "left",
                    "legend": {"showLegend": False}, "tooltip": {"mode": "single"}},
    }


def table(L, title, expr, w=12, h=8, desc="", rename=None, exclude=("Time", "__name__", "job", "instance"),
          unit="short", sort_by=None):
    return {
        "id": L.pid(), "type": "table", "title": title, "description": desc, "datasource": DS,
        "gridPos": L.place(w, h), "targets": [target(expr, instant=True, fmt="table")],
        "fieldConfig": {"defaults": {"unit": unit, "custom": {"align": "auto"}}, "overrides": []},
        "options": {"showHeader": True, "sortBy": sort_by or [], "cellHeight": "sm"},
        "transformations": [{"id": "organize", "options": {
            "excludeByName": {k: True for k in exclude}, "renameByName": rename or {}}}],
    }


def text(L, content, w=24, h=3, title=""):
    return {"id": L.pid(), "type": "text", "title": title, "gridPos": L.place(w, h),
            "options": {"mode": "markdown", "content": content}}


def row(L, title, collapsed=False):
    L.newline()
    p = {"id": L.pid(), "type": "row", "title": title, "collapsed": collapsed, "panels": [],
         "gridPos": {"x": 0, "y": L.y, "w": 24, "h": 1}}
    L.y += 1
    return p


def var_ds():
    return {"name": "ds", "label": "Datasource", "type": "datasource", "query": "prometheus",
            "current": {}, "hide": 0, "refresh": 1, "regex": "", "options": []}


def var_query(name, label, query, multi=True, include_all=True, all_value=".*"):
    v = {"name": name, "label": label, "type": "query", "datasource": DS,
         "query": {"query": query, "refId": "PrometheusVariableQueryEditor-VariableQuery", "qryType": 1},
         "definition": query, "refresh": 2, "multi": multi, "includeAll": include_all, "sort": 1,
         "current": {}, "hide": 0, "regex": "", "options": []}
    if include_all:
        v["allValue"] = all_value
        v["current"] = {"selected": True, "text": ["All"], "value": ["$__all"]}
    return v


LATENCY_ANNOTATION = {
    "name": "Đổi hồ sơ độ trễ", "datasource": {"type": "grafana", "uid": "-- Grafana --"}, "enable": True,
    "iconColor": "orange", "target": {"type": "tags", "tags": ["latency-profile"], "limit": 100, "matchAny": True},
}
BUILTIN_ANNOTATION = {
    "builtIn": 1, "datasource": {"type": "grafana", "uid": "-- Grafana --"}, "enable": True, "hide": True,
    "iconColor": "rgba(0, 211, 255, 1)", "name": "Annotations & Alerts", "type": "dashboard",
}


def dashboard(uid, title, panels, variables, desc, refresh="10s", time_from="now-30m"):
    return {
        "uid": uid, "title": title, "description": desc, "tags": TAGS, "editable": True, "graphTooltip": 1,
        "schemaVersion": 41, "version": 1, "refresh": refresh, "timezone": "browser",
        "time": {"from": time_from, "to": "now"},
        "timepicker": {"refresh_intervals": ["5s", "10s", "30s", "1m", "5m"]},
        "templating": {"list": [var_ds()] + variables},
        "annotations": {"list": [BUILTIN_ANNOTATION, LATENCY_ANNOTATION]},
        "links": [{"type": "dashboards", "tags": ["upi-poc"], "asDropdown": True, "title": "UPI PoC",
                   "includeVars": True, "keepTime": True}],
        "panels": panels,
    }


SITE = 'site=~"$site"'
PU = f'job="pu",{SITE}'
UP_MAP = [{"type": "value", "options": {"0": {"text": "DOWN", "color": "red"}, "1": {"text": "UP", "color": "green"}}}]
Q = lambda q, by: f"histogram_quantile({q}, sum by (le, {by}) (rate({{metric}}[1m])))"  # noqa: E731


def hq(q, metric, sel, by, scale=""):
    return f"histogram_quantile({q}, sum by (le{', ' + by if by else ''}) (rate({metric}_bucket{{{sel}}}[$__rate_interval]))){scale}"


# ---------------------------------------------------------------- 00 Tổng quan
def d_overview():
    L = Layout()
    P = []
    P.append(row(L, "Giao dịch (PU)"))
    P += [
        stat(L, "TPS", f'sum(rate(upi_txn_total{{{PU}}}[1m]))', "reqps", decimals=1, desc="Tổng giao dịch hoàn tất mỗi giây (mọi status) trên các site đã chọn"),
        stat(L, "Tỉ lệ SUCCESS", f'sum(rate(upi_txn_total{{{PU},status="SUCCESS"}}[5m])) / sum(rate(upi_txn_total{{{PU}}}[5m]))', "percentunit",
             steps=[(None, "red"), (0.95, "orange"), (0.99, "green")], decimals=2),
        stat(L, "p99 PU", hq(0.99, "upi_txn_latency_seconds", PU, ""), "s", steps=[(None, "green"), (0.2, "orange"), (0.5, "red")], decimals=3),
        stat(L, "PENDING / s", f'sum(rate(upi_txn_total{{{PU},status="PENDING"}}[1m])) or vector(0)', "reqps", steps=[(None, "green"), (0.01, "orange")], decimals=2,
             desc="Trả PENDING (sync timeout hoặc fencing sau khi tiền đã chuyển); recovery hoàn tất sau"),
        stat(L, "FENCED / s", f'sum(rate(upi_fenced_total{{{PU}}}[1m])) or vector(0)', "reqps", steps=[(None, "green"), (0.01, "red")], decimals=2),
        stat(L, "Vi phạm bất biến", 'sum(verifier_violations_total) or vector(0)', "short", steps=[(None, "green"), (1, "red")],
             desc="Từ ctl verify --prom-out (textfile). Không có dữ liệu nếu chưa thu thập file này"),
    ]
    P += [
        timeseries(L, "TPS theo site nhận (ingress)", [(f'sum by (ingress_dc) (rate(upi_txn_total{{{PU}}}[$__rate_interval]))', "{{ingress_dc}}")], "reqps", stack=True),
        timeseries(L, "Kết quả theo status / code", [(f'sum by (status, code) (rate(upi_txn_total{{{PU}}}[$__rate_interval]))', "{{status}} {{code}}")], "reqps", stack=True),
        timeseries(L, "p99 theo ingress → owner", [(hq(0.99, "upi_txn_latency_seconds", PU, "ingress_dc, owner_dc"), "{{ingress_dc}} → {{owner_dc}}")], "s"),
        timeseries(L, "p99 phía client (loadgen)", [(hq(0.99, "loadgen_latency_seconds", f'job="loadgen",{SITE}', "ingress_dc, owner_dc"), "{{ingress_dc}} → {{owner_dc}}")], "s"),
    ]
    P.append(row(L, "WAN và nhân bản"))
    P += [
        timeseries(L, "RTT ICMP giữa site (overlay)", [('probe_icmp_duration_seconds{job="wan_icmp",phase="rtt"}', "{{src}} → {{dst}}")], "s", w=8),
        timeseries(L, "KeyDB nhân bản một chiều p99", [(hq(0.99, "keydb_repl_lag_ms", 'job="lag_probe",method="oneway"', "src, dst"), "{{src}} → {{dst}}")], "ms", w=8),
        timeseries(L, "MirrorMaker 2 p99", [(hq(0.99, "kafka_mm2_lag_ms", 'job="lag_probe"', "src, dst"), "{{src}} → {{dst}}")], "ms", w=8),
    ]
    P.append(row(L, "Trạng thái thành phần"))
    P += [
        state_timeline(L, "Target Prometheus (up)", [('up', "{{job}} {{vm}}")], h=14, mappings=UP_MAP,
                       desc="Mỗi dòng một target; đỏ là Prometheus không scrape được"),
    ]
    return dashboard("upi-overview", "00 Tổng quan", P, [
        var_query("site", "Site", 'label_values(up{job="pu"}, site)')],
        "Tổng quan PoC multi-DC: giao dịch, độ trễ WAN, nhân bản, trạng thái target")


# ---------------------------------------------------------------- 01 WAN
def d_wan():
    L = Layout()
    P = [text(L, "RTT đo bằng blackbox trên `app-<src>` tới IP overlay của `data-<dst>` (qua WireGuard, có netem). "
                 "So với hồ sơ: L1 = SG–HAN 25 / SG–HL 30 / HAN–HL 20 ms; L2 = 40 ms mọi cặp; L3 = L1 + jitter ±5 ms, mất gói 0,5 %. "
                 "Mũi tên cam trên biểu đồ: lúc đổi hồ sơ (annotation `latency-profile`).", h=3)]
    P.append(row(L, "Blackbox"))
    P += [
        timeseries(L, "RTT ICMP (ms)", [('probe_icmp_duration_seconds{job="wan_icmp",phase="rtt",src=~"$src",dst=~"$dst"} * 1000', "{{src}} → {{dst}}")], "ms"),
        timeseries(L, "TCP connect tới KeyDB (ms)", [('probe_duration_seconds{job="wan_tcp_keydb",src=~"$src",dst=~"$dst"} * 1000', "{{src}} → {{dst}}")], "ms"),
        timeseries(L, "Probe thành công (trung bình 1 phút)", [('avg_over_time(probe_success{job=~"wan_.*",src=~"$src",dst=~"$dst"}[1m])', "{{job}} {{src}} → {{dst}}")],
                   "percentunit", minv=0, maxv=1, desc="Dưới 1: mất gói (L3) hoặc phân vùng (L4)"),
        table(L, "RTT hiện tại (ms)", 'probe_icmp_duration_seconds{job="wan_icmp",phase="rtt",src=~"$src",dst=~"$dst"} * 1000',
              exclude=("Time", "__name__", "job", "instance", "phase"), rename={"Value": "RTT (ms)"}, unit="ms"),
    ]
    P.append(row(L, "Ứng dụng đo được"))
    P += [
        timeseries(L, "KeyDB round-trip (lag-probe) p50 / p99", [
            (hq(0.5, "keydb_repl_lag_ms", 'job="lag_probe",method="rtt"', "src, dst"), "p50 {{src}} → {{dst}}"),
            (hq(0.99, "keydb_repl_lag_ms", 'job="lag_probe",method="rtt"', "src, dst"), "p99 {{src}} → {{dst}}")], "ms"),
        timeseries(L, "Chặng forward giữa site (PU) p50 / p99", [
            (hq(0.5, "upi_stage_latency_seconds", f'{PU},stage="forward"', "site"), "p50 {{site}}"),
            (hq(0.99, "upi_stage_latency_seconds", f'{PU},stage="forward"', "site"), "p99 {{site}}")], "s"),
        timeseries(L, "Envoy: thời gian kết nối upstream p99", [
            (hq(0.99, "envoy_cluster_upstream_cx_connect_ms", f'job="envoy",{SITE},envoy_cluster_name=~"home_.*"', "site, envoy_cluster_name"), "{{site}} → {{envoy_cluster_name}}")], "ms"),
        timeseries(L, "Envoy: thời gian request upstream p99", [
            (hq(0.99, "envoy_cluster_upstream_rq_time", f'job="envoy",{SITE},envoy_cluster_name=~"home_.*"', "site, envoy_cluster_name"), "{{site}} → {{envoy_cluster_name}}")], "ms",
            desc="Request chuyển về home DC (single-writer). Có dữ liệu khi có tải"),
    ]
    P.append(row(L, "Lưu lượng WireGuard"))
    P += [
        timeseries(L, "Nhận theo interface wg-*", [(f'sum by (vm, device) (rate(node_network_receive_bytes_total{{job="node",{SITE},device=~"wg-.*"}}[$__rate_interval])) * 8', "{{vm}} {{device}}")], "bps"),
        timeseries(L, "Gửi theo interface wg-*", [(f'sum by (vm, device) (rate(node_network_transmit_bytes_total{{job="node",{SITE},device=~"wg-.*"}}[$__rate_interval])) * 8', "{{vm}} {{device}}")], "bps"),
        timeseries(L, "Gói bị drop trên wg-*", [(f'sum by (vm, device) (rate(node_network_receive_drop_total{{job="node",{SITE},device=~"wg-.*"}}[$__rate_interval]) + rate(node_network_transmit_drop_total{{job="node",{SITE},device=~"wg-.*"}}[$__rate_interval]))', "{{vm}} {{device}}")], "pps", w=24),
    ]
    return dashboard("upi-wan", "01 WAN và độ trễ", P, [
        var_query("site", "Site", 'label_values(up{job="node"}, site)'),
        var_query("src", "Từ site", 'label_values(probe_success{job="wan_icmp"}, src)'),
        var_query("dst", "Tới site", 'label_values(probe_success{job="wan_icmp"}, dst)')],
        "RTT giữa site, hồ sơ netem, lưu lượng WireGuard")


# ---------------------------------------------------------------- 02 Giao dịch
def d_txn():
    L = Layout()
    P = []
    P.append(row(L, "PU"))
    P += [
        timeseries(L, "TPS theo status", [(f'sum by (status) (rate(upi_txn_total{{{PU}}}[$__rate_interval]))', "{{status}}")], "reqps", stack=True),
        timeseries(L, "Không thành công theo code", [(f'sum by (code) (rate(upi_txn_total{{{PU},code!="OK"}}[$__rate_interval]))', "{{code}}")], "reqps", stack=True),
        timeseries(L, "Độ trễ PU p50 / p99 / p99.9", [
            (hq(0.5, "upi_txn_latency_seconds", PU, ""), "p50"),
            (hq(0.99, "upi_txn_latency_seconds", PU, ""), "p99"),
            (hq(0.999, "upi_txn_latency_seconds", PU, ""), "p99.9")], "s"),
        timeseries(L, "p99 theo ingress → owner", [(hq(0.99, "upi_txn_latency_seconds", PU, "ingress_dc, owner_dc"), "{{ingress_dc}} → {{owner_dc}}")], "s"),
        timeseries(L, "Độ trễ từng chặng p99", [(hq(0.99, "upi_stage_latency_seconds", PU, "stage"), "{{stage}}")], "s"),
        timeseries(L, "TPS theo chế độ ghi", [(f'sum by (mode) (rate(upi_txn_total{{{PU}}}[$__rate_interval]))', "{{mode}}")], "reqps", stack=True),
        timeseries(L, "Sync timeout (trả PENDING, xử lý tiếp nền)", [(f'sum by (ingress_dc, owner_dc) (rate(upi_pay_sync_timeout_total{{{PU}}}[$__rate_interval]))', "{{ingress_dc}} → {{owner_dc}}")], "reqps"),
        timeseries(L, "Giao dịch đang xử lý", [(f'sum by (site) (upi_inflight{{{PU}}})', "{{site}}")], "short"),
    ]
    P.append(row(L, "KeyDB (script Lua, WAIT)"))
    P += [
        timeseries(L, "Kết quả script Lua", [(f'sum by (script, result) (rate(upi_keydb_script_total{{{PU}}}[$__rate_interval]))', "{{script}} {{result}}")], "ops"),
        timeseries(L, "Số replica xác nhận WAIT (trung bình)", [(f'sum by (site) (rate(upi_wait_acks_sum{{{PU}}}[$__rate_interval])) / sum by (site) (rate(upi_wait_acks_count{{{PU}}}[$__rate_interval]))', "{{site}}")], "short", decimals=2,
                   desc="Chế độ single-writer-wait: số replica xác nhận ghi trong WAIT_TIMEOUT_MS"),
    ]
    P.append(row(L, "Client (loadgen) và gateway"))
    LG = f'job="loadgen",{SITE}'
    P += [
        timeseries(L, "Loadgen: TPS theo status", [(f'sum by (status) (rate(loadgen_requests_total{{{LG}}}[$__rate_interval]))', "{{status}}")], "reqps", stack=True),
        timeseries(L, "Loadgen: p50 / p99 phía client", [
            (hq(0.5, "loadgen_latency_seconds", LG, "ingress_dc"), "p50 {{ingress_dc}}"),
            (hq(0.99, "loadgen_latency_seconds", LG, "ingress_dc"), "p99 {{ingress_dc}}")], "s"),
        timeseries(L, "Loadgen: request bị bỏ", [(f'sum by (reason) (rate(loadgen_dropped_total{{{LG}}}[$__rate_interval]))', "{{reason}}")], "reqps",
                   desc="Agent không kịp gửi theo nhịp mở (open-loop): kết quả đo không còn đúng tải mục tiêu"),
        timeseries(L, "HAProxy: request theo frontend", [(f'sum by (site, proxy) (rate(haproxy_frontend_http_requests_total{{job="haproxy",{SITE}}}[$__rate_interval]))', "{{site}} {{proxy}}")], "reqps"),
        timeseries(L, "HAProxy: phản hồi 5xx theo backend", [(f'sum by (site, proxy) (rate(haproxy_backend_http_responses_total{{job="haproxy",{SITE},code="5xx"}}[$__rate_interval]))', "{{site}} {{proxy}}")], "reqps"),
        timeseries(L, "HAProxy: thời gian phản hồi backend (trung bình)", [(f'haproxy_backend_response_time_average_seconds{{job="haproxy",{SITE}}}', "{{site}} {{proxy}}")], "s"),
    ]
    return dashboard("upi-transactions", "02 Giao dịch", P, [
        var_query("site", "Site", 'label_values(up{job="pu"}, site)')],
        "Thông lượng, độ trễ, kết quả giao dịch phía PU, client và gateway")


# ---------------------------------------------------------------- 03 Nhân bản
def d_repl():
    L = Layout()
    P = []
    P.append(row(L, "KeyDB active-replica"))
    KD = f'job="keydb",{SITE}'
    P += [
        timeseries(L, "Nhân bản một chiều p50 / p99 (lag-probe)", [
            (hq(0.5, "keydb_repl_lag_ms", 'job="lag_probe",method="oneway"', "src, dst"), "p50 {{src}} → {{dst}}"),
            (hq(0.99, "keydb_repl_lag_ms", 'job="lag_probe",method="oneway"', "src, dst"), "p99 {{src}} → {{dst}}")], "ms"),
        timeseries(L, "Lag theo exporter (giây kể từ lần IO cuối với master)", [(f'redis_master_last_io_seconds_ago{{{KD}}}', "{{site}} ← {{master_host}}")], "s"),
        state_timeline(L, "Liên kết master (master_link_up)", [(f'redis_master_link_up{{{KD}}}', "{{site}} ← {{master_host}}")], w=12, h=7, mappings=UP_MAP),
        timeseries(L, "Full resync và partial resync", [
            (f'increase(redis_replica_resyncs_full{{{KD}}}[$__rate_interval])', "full {{site}}"),
            (f'increase(redis_replica_partial_resync_accepted{{{KD}}}[$__rate_interval])', "partial OK {{site}}"),
            (f'increase(redis_replica_partial_resync_denied{{{KD}}}[$__rate_interval])', "partial denied {{site}}")], "short",
            desc="Full resync sau phân vùng nghĩa là backlog (1 GB) không đủ"),
        timeseries(L, "Đồng bộ đang chạy", [(f'redis_master_sync_in_progress{{{KD}}}', "{{site}} ← {{master_host}}")], "short"),
    ]
    P.append(row(L, "Kafka, MirrorMaker 2, outbox"))
    KF = f'job="kafka",{SITE}'
    P += [
        timeseries(L, "MirrorMaker 2 p50 / p99 (lag-probe)", [
            (hq(0.5, "kafka_mm2_lag_ms", 'job="lag_probe"', "src, dst"), "p50 {{src}} → {{dst}}"),
            (hq(0.99, "kafka_mm2_lag_ms", 'job="lag_probe"', "src, dst"), "p99 {{src}} → {{dst}}")], "ms"),
        timeseries(L, "Outbox chưa relay (entry)", [(f'upi_outbox_lag{{{PU}}}', "{{dc}}")], "short",
                   desc="Số entry trong stream outbox:<dc> chưa đưa sang Kafka/Cassandra"),
        timeseries(L, "Áp credit sau khi nhận event p50 / p99", [
            (hq(0.5, "upi_credit_apply_lag_seconds", PU, "site"), "p50 {{site}}"),
            (hq(0.99, "upi_credit_apply_lag_seconds", PU, "site"), "p99 {{site}}")], "s"),
        timeseries(L, "Consumer group lag", [(f'sum by (site, consumergroup, topic) (kafka_consumergroup_lag{{{KF}}})', "{{site}} {{consumergroup}} {{topic}}")], "short",
                   desc="Gồm credit-applier, urcs-sim và các nhóm MM2"),
        timeseries(L, "Message ghi vào topic (theo site)", [(f'sum by (site, topic) (rate(kafka_topic_partition_current_offset{{{KF},topic!~"__.*|mm2-.*|.*\\\\.internal|heartbeats|.*checkpoints.*"}}[$__rate_interval]))', "{{site}} {{topic}}")], "short", w=24,
                   desc="Topic dạng <site>.<topic> là bản mirror do MM2 ghi"),
    ]
    return dashboard("upi-replication", "03 Nhân bản và độ trễ dữ liệu", P, [
        var_query("site", "Site", 'label_values(up{job="keydb"}, site)')],
        "KeyDB mesh, MirrorMaker 2, outbox, áp credit")


# ---------------------------------------------------------------- 04 Ownership / fencing
def d_owner():
    L = Layout()
    P = []
    P.append(row(L, "Quyền sở hữu ngân hàng"))
    P += [
        table(L, "Owner và epoch hiện tại", 'max by (bank, owner_dc) (upi_ownership_epoch{job="pu"})', w=10, h=12,
              exclude=("Time",), rename={"bank": "Ngân hàng", "owner_dc": "Owner DC", "Value": "Epoch"}, sort_by=[{"displayName": "Ngân hàng"}],
              desc="Theo cache owner của các PU (gộp mọi site)"),
        timeseries(L, "Epoch theo ngân hàng", [('max by (bank) (upi_ownership_epoch{job="pu",bank=~"$bank"})', "{{bank}}")], "short", w=14, h=12, decimals=0,
                   desc="Epoch tăng = takeover"),
    ]
    P.append(row(L, "Fencing và recovery"))
    P += [
        timeseries(L, "Request bị fence theo ngân hàng / lý do", [(f'sum by (bank, reason) (rate(upi_fenced_total{{{PU},bank=~"$bank"}}[$__rate_interval]))', "{{bank}} {{reason}}")], "reqps",
                   desc="zk_suspended: mất ZooKeeper, PU tự fence; epoch: epoch trong KeyDB đã tăng; not_owner: bank thuộc DC khác"),
        timeseries(L, "Recovery: chuyển trạng thái", [(f'sum by (from_state, to_state) (rate(upi_recovery_actions_total{{{PU}}}[$__rate_interval]))', "{{from_state}} → {{to_state}}")], "ops"),
        timeseries(L, "Giao dịch đang xử lý theo ngân hàng / trạng thái", [(f'sum by (bank, state) (upi_inflight{{{PU},bank=~"$bank"}}) > 0', "{{bank}} {{state}}")], "short"),
        timeseries(L, "Net debit theo ngân hàng (đơn vị nhỏ nhất)", [(f'avg by (bank) (upi_net_debit_minor{{job="pu",bank=~"$bank"}})', "{{bank}}")], "short",
                   desc="nd:{bank} = tiền chuyển đi (reserve) trừ tiền nhận về (credit) từ lúc init; không có chu kỳ quyết toán nên không tự về 0. "
                        "Âm = ngân hàng nhận nhiều hơn chuyển (bình thường). Dương bị chặn bởi capMinor: chạm cap thì trả LIMIT_EXCEEDED. "
                        "Mỗi site có một bản sao của cùng key (KeyDB mesh); panel lấy trung bình các bản sao"),
        timeseries(L, "Tổng net debit 12 ngân hàng (bảo toàn)", [(f'sum by (exported_site) (upi_net_debit_minor{{job="pu"}})', "bản sao tại {{exported_site}}")], "short",
                   desc="Phải xấp xỉ số tiền đang xử lý (đã reserve, chưa credit) cộng credit đang trên đường qua Kafka/MM2, tức >= 0 và về 0 khi hệ thống drain. "
                        "Âm hoặc tăng dần khi không có tải = mất cân bằng (trừ hai lần / thiếu credit)"),
        timeseries(L, "Lệch giữa các bản sao KeyDB (max − min)", [(f'max by (bank) (upi_net_debit_minor{{job="pu",bank=~"$bank"}}) - min by (bank) (upi_net_debit_minor{{job="pu",bank=~"$bank"}})', "{{bank}}")], "short",
                   desc="Do độ trễ nhân bản KeyDB và thời điểm đọc gauge khác nhau; phải về 0 khi không có tải"),
        stat(L, "Vi phạm bất biến (I1–I6)", 'sum by (invariant) (verifier_violations_total)', "short", w=24, h=4, steps=[(None, "green"), (1, "red")],
             legend="{{invariant}}", graph=False,
             desc="Ghi bởi `upi-ctl verify --prom-out <file>`; cần đưa file vào textfile collector để Prometheus thu"),
    ]
    P.append(row(L, "ZooKeeper"))
    ZK = 'job="zookeeper"'
    P += [
        state_timeline(L, "ZooKeeper up", [(f'up{{{ZK}}}', "{{vm}}")], w=8, h=6, mappings=UP_MAP),
        stat(L, "Leader (uptime)", f'max by (vm) (leader_uptime{{{ZK}}})', "ms", w=8, h=6, legend="{{vm}}", color_mode="value", graph=False,
             desc="Chỉ node leader xuất metric này"),
        stat(L, "Quorum size", f'max(quorum_size{{{ZK}}})', "short", w=8, h=6, steps=[(None, "red"), (2, "orange"), (3, "green")], graph=False),
        timeseries(L, "Độ trễ xử lý trung bình", [(f'avg_latency{{{ZK}}}', "{{vm}}")], "ms", w=8),
        timeseries(L, "Kết nối và watch", [(f'num_alive_connections{{{ZK}}}', "conn {{vm}}"), (f'watch_count{{{ZK}}}', "watch {{vm}}")], "short", w=8),
        timeseries(L, "Request đang chờ / znode / ephemeral", [
            (f'outstanding_requests{{{ZK}}}', "outstanding {{vm}}"),
            (f'ephemerals_count{{{ZK}}}', "ephemeral {{vm}}")], "short", w=8,
            desc="Ephemeral gồm lease /upi/leases/<bank> và node bầu leader của PU"),
    ]
    return dashboard("upi-ownership", "04 Ownership, fencing, bất biến", P, [
        var_query("site", "Site", 'label_values(up{job="pu"}, site)'),
        var_query("bank", "Ngân hàng", 'label_values(upi_ownership_epoch, bank)')],
        "Owner, epoch, fencing, recovery, net debit, ZooKeeper")


# ---------------------------------------------------------------- 05 Hạ tầng
def d_infra():
    L = Layout()
    N = 'job="node",vm=~"$vm"'
    P = []
    P.append(row(L, "VM"))
    P += [
        timeseries(L, "CPU sử dụng", [(f'1 - avg by (vm) (rate(node_cpu_seconds_total{{{N},mode="idle"}}[$__rate_interval]))', "{{vm}}")], "percentunit", w=8, minv=0, maxv=1),
        timeseries(L, "Bộ nhớ sử dụng", [(f'1 - node_memory_MemAvailable_bytes{{{N}}} / node_memory_MemTotal_bytes{{{N}}}', "{{vm}}")], "percentunit", w=8, minv=0, maxv=1),
        timeseries(L, "Load 1 phút / số CPU", [(f'node_load1{{{N}}} / on (vm) count by (vm) (node_cpu_seconds_total{{{N},mode="idle"}})', "{{vm}}")], "short", w=8),
        timeseries(L, "Disk bận (io time)", [(f'max by (vm, device) (rate(node_disk_io_time_seconds_total{{{N},device!~"loop.*|sr.*"}}[$__rate_interval]))', "{{vm}} {{device}}")], "percentunit", w=8, minv=0, maxv=1),
        timeseries(L, "Dung lượng trống", [(f'node_filesystem_avail_bytes{{{N},fstype!~"tmpfs|overlay|squashfs"}} / node_filesystem_size_bytes{{{N},fstype!~"tmpfs|overlay|squashfs"}}', "{{vm}} {{mountpoint}}")], "percentunit", w=8, minv=0, maxv=1),
        timeseries(L, "Pressure CPU / IO / memory (PSI)", [
            (f'rate(node_pressure_cpu_waiting_seconds_total{{{N}}}[$__rate_interval])', "cpu {{vm}}"),
            (f'rate(node_pressure_io_stalled_seconds_total{{{N}}}[$__rate_interval])', "io {{vm}}"),
            (f'rate(node_pressure_memory_stalled_seconds_total{{{N}}}[$__rate_interval])', "mem {{vm}}")], "percentunit", w=8),
        timeseries(L, "Mạng underlay (ens*/eth*) nhận + gửi", [(f'sum by (vm) (rate(node_network_receive_bytes_total{{{N},device=~"en.*|eth.*"}}[$__rate_interval]) + rate(node_network_transmit_bytes_total{{{N},device=~"en.*|eth.*"}}[$__rate_interval])) * 8', "{{vm}}")], "bps", w=12),
        timeseries(L, "TCP retransmit", [(f'rate(node_netstat_Tcp_RetransSegs{{{N}}}[$__rate_interval])', "{{vm}}")], "pps", w=12,
                   desc="Tăng mạnh khi có jitter / mất gói (L3)"),
    ]
    P.append(row(L, "KeyDB"))
    KD = 'job="keydb"'
    P += [
        timeseries(L, "Lệnh / giây", [(f'rate(redis_commands_processed_total{{{KD}}}[$__rate_interval])', "{{vm}}")], "ops", w=8),
        timeseries(L, "Bộ nhớ dùng", [(f'redis_memory_used_bytes{{{KD}}}', "{{vm}}")], "bytes", w=8),
        timeseries(L, "Client kết nối / replica", [(f'redis_connected_clients{{{KD}}}', "client {{vm}}"), (f'redis_connected_slaves{{{KD}}}', "replica {{vm}}")], "short", w=8),
        timeseries(L, "Số key", [(f'sum by (vm) (redis_db_keys{{{KD}}})', "{{vm}}")], "short", w=12),
        timeseries(L, "Băng thông KeyDB", [(f'rate(redis_net_input_bytes_total{{{KD}}}[$__rate_interval]) * 8', "in {{vm}}"), (f'rate(redis_net_output_bytes_total{{{KD}}}[$__rate_interval]) * 8', "out {{vm}}")], "bps", w=12),
    ]
    P.append(row(L, "Kafka, gateway"))
    P += [
        stat(L, "Kafka broker", 'sum by (vm) (kafka_brokers{job="kafka"})', "short", w=6, h=5, legend="{{vm}}", graph=False, steps=[(None, "red"), (1, "green")]),
        timeseries(L, "Kafka: message / giây theo site", [('sum by (vm) (rate(kafka_topic_partition_current_offset{job="kafka",topic!~"__.*"}[$__rate_interval]))', "{{vm}}")], "short", w=18, h=5),
        state_timeline(L, "HAProxy backend", [('haproxy_backend_status{job="haproxy",state="UP"}', "{{vm}} {{proxy}}")], w=12, h=6, mappings=UP_MAP),
        state_timeline(L, "Envoy cluster có host khỏe", [('clamp_max(envoy_cluster_membership_healthy{job="envoy"}, 1)', "{{vm}} {{envoy_cluster_name}}")], w=12, h=6, mappings=UP_MAP),
    ]
    return dashboard("upi-infra", "05 Hạ tầng", P, [
        var_query("vm", "VM", 'label_values(up{job="node"}, vm)')],
        "Tài nguyên 6 VM, KeyDB, Kafka, HAProxy, Envoy", refresh="30s", time_from="now-1h")


def main():
    for name, fn in [("00-overview", d_overview), ("01-wan", d_wan), ("02-transactions", d_txn),
                     ("03-replication", d_repl), ("04-ownership-fencing", d_owner), ("05-infrastructure", d_infra)]:
        d = fn()
        (OUT / f"{name}.json").write_text(json.dumps(d, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        n = sum(1 for p in d["panels"] if p["type"] != "row")
        print(f"{name}.json  uid={d['uid']}  panels={n}")


if __name__ == "__main__":
    main()
