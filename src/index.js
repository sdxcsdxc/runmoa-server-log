import { Client } from 'pg';

export default {
  // ① 1분마다 실행: "크론이 정상 실행됨"을 성공(OK=1)으로 로그에 기록
  async scheduled(event, env, ctx) {
    const start = Date.now();
    let ok = 1;             // 크론이 여기까지 오면 성공
    let status = 200;       // 임의의 정상 코드
    let err = null;

    try {
      // 여기서 추가로 무언가 계산/업무를 해도 됨
    } catch (e) {
      // 혹시 위 블록에서 예외가 나면 실패로 기록
      ok = 0;
      status = null;
      err = e && e.message ? e.message : String(e);
    }

    const ms = Date.now() - start;
    const client = new Client({ connectionString: env.NEON_DB.connectionString });
    await client.connect();
    try {
      await client.query(
        'INSERT INTO server_logs (ts, ok, http_status, ms, error) VALUES ($1, $2, $3, $4, $5)',
        [new Date().toISOString(), ok, status, ms, err]
      );
    } finally {
      try { await client.end(); } catch {}
    }
  },

  // ② 페이지/데이터 API
  async fetch(req, env) {
    const url = new URL(req.url);
    const path = url.pathname;

    // -----------------------
    // Server-log Count API (Neon)
    // -----------------------
    if (path === "/count") {
      const before = url.searchParams.get("before");
      const after  = url.searchParams.get("after");

      const client = new Client({ connectionString: env.NEON_DB.connectionString });
      await client.connect();
      try {
        let sql;
        let params;
        
        if (after && before) {
          // 날짜 범위 카운팅
          sql = `SELECT COUNT(*) as total, 
                        COUNT(CASE WHEN ok = 1 THEN 1 END) as ok_count,
                        COUNT(CASE WHEN ok = 0 THEN 1 END) as fail_count
                 FROM server_logs WHERE ts >= $1 AND ts <= $2`;
          params = [after, before];
        } else if (after) {
          sql = `SELECT COUNT(*) as total,
                        COUNT(CASE WHEN ok = 1 THEN 1 END) as ok_count,
                        COUNT(CASE WHEN ok = 0 THEN 1 END) as fail_count
                 FROM server_logs WHERE ts > $1`;
          params = [after];
        } else if (before) {
          sql = `SELECT COUNT(*) as total,
                        COUNT(CASE WHEN ok = 1 THEN 1 END) as ok_count,
                        COUNT(CASE WHEN ok = 0 THEN 1 END) as fail_count
                 FROM server_logs WHERE ts < $1`;
          params = [before];
        } else {
          sql = `SELECT COUNT(*) as total,
                        COUNT(CASE WHEN ok = 1 THEN 1 END) as ok_count,
                        COUNT(CASE WHEN ok = 0 THEN 1 END) as fail_count
                 FROM server_logs`;
          params = [];
        }
        
        const res = await client.query(sql, params);
        const counts = res.rows[0];
        
        return new Response(JSON.stringify({
          total: parseInt(counts.total),
          ok: parseInt(counts.ok_count),
          fail: parseInt(counts.fail_count)
        }), {
          headers: {
            "content-type": "application/json; charset=utf-8",
            "cache-control": "no-store",
          },
        });
      } finally {
        try { await client.end(); } catch {}
      }
    }

    // -----------------------
    // Server-log JSON API (Neon)
    // -----------------------
    if (path === "/logs") {
      const limit  = Math.min(parseInt(url.searchParams.get("limit") || "60", 10), 5000);
      const before = url.searchParams.get("before");
      const after  = url.searchParams.get("after");

      // 클라이언트에 디버깅 정보 반환
      if (url.searchParams.has('debug')) {
        return new Response(JSON.stringify({
          debug: true,
          params: { limit, before, after },
          sql: after && before ? 
            `SELECT * FROM server_logs WHERE ts >= '${after}' AND ts <= '${before}' ORDER BY ts DESC LIMIT ${limit}` :
            after ? 
            `SELECT * FROM server_logs WHERE ts > '${after}' ORDER BY ts DESC LIMIT ${limit}` :
            before ? 
            `SELECT * FROM server_logs WHERE ts < '${before}' ORDER BY ts DESC LIMIT ${limit}` :
            `SELECT * FROM server_logs ORDER BY ts DESC LIMIT ${limit}`
        }), {
          headers: { "content-type": "application/json" }
        });
      }

      const client = new Client({ connectionString: env.NEON_DB.connectionString });
      await client.connect();
      try {
        let rows;
        if (after && before) {
          // 날짜 범위 필터링 - limit가 있으면 적용 (과도한 전송 방지)
          const sql = `SELECT id, ts, ok, http_status, ms, error
                       FROM server_logs WHERE ts >= $1 AND ts <= $2 ORDER BY ts DESC LIMIT $3`;
          console.log('Date range SQL:', sql, [after, before, limit]);
          const res = await client.query(sql, [after, before, limit]);
          rows = res.rows;
        } else if (after) {
          const sql = `SELECT id, ts, ok, http_status, ms, error
                       FROM server_logs WHERE ts > $1 ORDER BY ts DESC LIMIT $2`;
          const res = await client.query(sql, [after, limit]);
          rows = res.rows;
        } else if (before) {
          const sql = `SELECT id, ts, ok, http_status, ms, error
                       FROM server_logs WHERE ts < $1 ORDER BY ts DESC LIMIT $2`;
          const res = await client.query(sql, [before, limit]);
          rows = res.rows;
        } else {
          const sql = `SELECT id, ts, ok, http_status, ms, error
                       FROM server_logs ORDER BY ts DESC LIMIT $1`;
          const res = await client.query(sql, [limit]);
          rows = res.rows;
        }
        
        console.log('SQL query result:', rows.length, 'rows');
        if (rows.length > 0) {
          console.log('First row:', rows[0].ts);
          console.log('Last row:', rows[rows.length - 1].ts);
        }
        
        return new Response(JSON.stringify(rows || []), {
          headers: {
            "content-type": "application/json; charset=utf-8",
            "cache-control": "no-store",
          },
        });
      } finally {
        try { await client.end(); } catch {}
      }
    }

    // -----------------------
    // API-log JSON API (Neon)
    // -----------------------
    if (path === "/api-log/logs") {
      const limitRaw = parseInt(url.searchParams.get("limit") || "60", 10);
      const limit  = Math.min(isNaN(limitRaw) ? 60 : limitRaw, 5000);
      const before = url.searchParams.get("before");
      const after  = url.searchParams.get("after");

      const client = new Client({ connectionString: env.NEON_DB.connectionString });
      await client.connect();
      try {
        let rows;
        if (after && before) {
          const sql = `SELECT id, ts, question, status, ms, ok, error
                       FROM api_logs WHERE ts >= $1 AND ts <= $2 ORDER BY ts DESC LIMIT $3`;
          const res = await client.query(sql, [after, before, limit]);
          rows = res.rows;
        } else if (after) {
          const sql = `SELECT id, ts, question, status, ms, ok, error
                       FROM api_logs WHERE ts > $1 ORDER BY ts DESC LIMIT $2`;
          const res = await client.query(sql, [after, limit]);
          rows = res.rows;
        } else if (before) {
          const sql = `SELECT id, ts, question, status, ms, ok, error
                       FROM api_logs WHERE ts < $1 ORDER BY ts DESC LIMIT $2`;
          const res = await client.query(sql, [before, limit]);
          rows = res.rows;
        } else {
          const sql = `SELECT id, ts, question, status, ms, ok, error
                       FROM api_logs ORDER BY ts DESC LIMIT $1`;
          const res = await client.query(sql, [limit]);
          rows = res.rows;
        }
        return new Response(JSON.stringify(rows || []), {
          headers: {
            "content-type": "application/json; charset=utf-8",
            "cache-control": "no-store",
          },
        });
      } finally {
        try { await client.end(); } catch { /* noop */ }
      }
    }

    // -----------------------
    // API-log Count API (Neon)
    // -----------------------
    if (path === "/api-log/count") {
      const before = url.searchParams.get("before");
      const after  = url.searchParams.get("after");

      const client = new Client({ connectionString: env.NEON_DB.connectionString });
      await client.connect();
      try {
        let sql;
        let params;
        if (after && before) {
          sql = `SELECT COUNT(*) as total,
                        COUNT(CASE WHEN ok = 1 THEN 1 END) as ok_count,
                        COUNT(CASE WHEN ok = 0 THEN 1 END) as fail_count
                 FROM api_logs WHERE ts >= $1 AND ts <= $2`;
          params = [after, before];
        } else if (after) {
          sql = `SELECT COUNT(*) as total,
                        COUNT(CASE WHEN ok = 1 THEN 1 END) as ok_count,
                        COUNT(CASE WHEN ok = 0 THEN 1 END) as fail_count
                 FROM api_logs WHERE ts > $1`;
          params = [after];
        } else if (before) {
          sql = `SELECT COUNT(*) as total,
                        COUNT(CASE WHEN ok = 1 THEN 1 END) as ok_count,
                        COUNT(CASE WHEN ok = 0 THEN 1 END) as fail_count
                 FROM api_logs WHERE ts < $1`;
          params = [before];
        } else {
          sql = `SELECT COUNT(*) as total,
                        COUNT(CASE WHEN ok = 1 THEN 1 END) as ok_count,
                        COUNT(CASE WHEN ok = 0 THEN 1 END) as fail_count
                 FROM api_logs`;
          params = [];
        }
        const res = await client.query(sql, params);
        const counts = res.rows[0];
        return new Response(JSON.stringify({
          total: parseInt(counts.total),
          ok: parseInt(counts.ok_count),
          fail: parseInt(counts.fail_count)
        }), {
          headers: {
            "content-type": "application/json; charset=utf-8",
            "cache-control": "no-store",
          },
        });
      } finally {
        try { await client.end(); } catch {}
      }
    }

    // -----------------------
    // Server-log HTML
    // -----------------------
    if (path === "/server-log" || path === "/") {
      const html = `<!doctype html>
<html lang="ko">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>서버 상태 로그</title>
  <link rel="icon" href="data:;base64,iVBORw0KGgo=" />
  <style>
    body { font-family: ui-sans-serif, system-ui, -apple-system, Segoe UI, Roboto, Noto Sans, Helvetica, Arial; margin: 20px; }
    table { border-collapse: collapse; width: 100%; font-size: 14px; }
    th, td { border-bottom: 1px solid #e5e7eb; padding: 8px; text-align: left; }
    th { background: #f9fafb; position: sticky; top: 0; }
    .ok { color: #16a34a; font-weight: 600; }
    .fail { color: #dc2626; font-weight: 600; }
    .muted { color: #6b7280; }
    .wrap { max-width: 960px; margin: 0 auto; }
    .header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 12px; flex-wrap: wrap; gap: 12px; }
    .mono { font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", "Courier New", monospace; }
    .actions { display:flex; gap:8px; align-items:center; flex-wrap: wrap; }
    .footer-actions { display:flex; gap:8px; align-items:center; justify-content:center; margin-top:12px; }
    button { padding:6px 10px; border:1px solid #cbd5e1; background:#fff; border-radius:6px; cursor:pointer; }
    /* 더 불러오기 버튼 크게 */
    #loadMoreBtn { padding:12px 20px; font-size:16px; border-radius:10px; }
    button[disabled] { opacity:0.5; cursor:not-allowed; }
    /* 날짜 필터 스타일 */
    .filter-section { background: #f8fafc; padding: 16px; border-radius: 8px; margin-bottom: 16px; border: 1px solid #e2e8f0; }
    .filter-row { display: flex; gap: 12px; align-items: center; flex-wrap: wrap; margin-bottom: 12px; }
    .filter-group { display: flex; align-items: center; gap: 8px; }
    .filter-group label { font-weight: 500; color: #374151; }
    input[type="date"] { padding: 6px 8px; border: 1px solid #d1d5db; border-radius: 4px; font-size: 14px; }
    .stats { display: flex; gap: 20px; align-items: center; font-weight: 500; }
    .stat-item { display: flex; align-items: center; gap: 6px; }
    .stat-value { font-weight: 600; color: #1f2937; }
    .stat-ok { color: #16a34a; }
    .stat-fail { color: #dc2626; }
  </style>
</head>
<body>
  <div class="wrap">
    <div class="header">
      <h1 style="margin:0">서버 상태 로그</h1>
      <div class="actions">
        <div class="muted">자동 새로고침: <span id="countdown">60</span>s</div>
      </div>
    </div>
    
    <!-- 날짜 필터 섹션 -->
    <div class="filter-section">
      <div class="filter-row">
        <div class="filter-group">
          <label for="startDate">시작일:</label>
          <input type="date" id="startDate" value="">
        </div>
        <div class="filter-group">
          <label for="endDate">종료일:</label>
          <input type="date" id="endDate" value="">
        </div>
        <button id="applyFilter">적용</button>
        <button id="clearFilter">초기화</button>
      </div>
      <div class="stats">
        <div class="stat-item">
          <span>총 건수:</span>
          <span class="stat-value" id="totalCount">0</span>
        </div>
        <div class="stat-item">
          <span class="stat-ok">OK:</span>
          <span class="stat-ok stat-value" id="okCount">0</span>
        </div>
        <div class="stat-item">
          <span class="stat-fail">FAIL:</span>
          <span class="stat-fail stat-value" id="failCount">0</span>
        </div>
      </div>
    </div>
    <table id="tbl">
      <thead>
        <tr>
          <th>시간</th>
          <th>결과</th>
          <th>Status</th>
          <th>실행(ms)</th>
          <th>에러</th>
        </tr>
      </thead>
      <tbody></tbody>
    </table>
    <div class="footer-actions">
      <button id="loadMoreBtn">더 불러오기</button>
      <span id="endIndicator" class="muted" style="display:none;">마지막 로그까지 불러왔습니다</span>
    </div>
  </div>

 <script>
  const tbody = document.querySelector("#tbl tbody");
  const countdownEl = document.getElementById("countdown");
  const loadMoreBtn = document.getElementById("loadMoreBtn");
  const endIndicator = document.getElementById("endIndicator");

  // 🇰🇷 보기용 포맷터
  const dtf = new Intl.DateTimeFormat("ko-KR", {
    year:"numeric", month:"2-digit", day:"2-digit", weekday:"short",
    hour:"2-digit", minute:"2-digit", second:"2-digit",
    hour12:false, timeZone:"Asia/Seoul"
  });
  
  // 🚀 성능 최적화: 날짜 포맷터 캐싱
  const tsFormatCache = new Map();
  const formatTs = (iso) => {
    if (tsFormatCache.has(iso)) return tsFormatCache.get(iso);
    const d = new Date(iso);
    const formatted = isNaN(d) ? iso : dtf.format(d);
    tsFormatCache.set(iso, formatted);
    return formatted;
  };
  
  const escapeHtml = (s) => String(s).replace(/[&<>"']/g, m => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[m]));

  let newestTs = null; // 현재 테이블에서 가장 최신 ts
  let oldestTs = null; // 현재 테이블에서 가장 과거 ts
  let loadingMore = false;
  const MAX_ROWS = 1000; // DOM 과부하 방지: 최대 1000행만 유지

  // 행 렌더(append/prepend)
  function renderRows(rows, { prepend = false } = {}) {
    if (!rows || rows.length === 0) return;
    
    console.log('renderRows called with:', rows.length, 'rows');
    console.log('tbody element:', tbody);
    
    const html = rows.map(r => {
      const cls = r.ok ? "ok" : "fail";
      const err = r.error ? escapeHtml(r.error) : "";
      return '<tr data-ts="' + r.ts + '">' +
        '<td><span class="mono" title="' + r.ts + '">' + formatTs(r.ts) + '</span></td>' +
        '<td class="' + cls + '">' + (r.ok ? "OK" : "FAIL") + '</td>' +
        '<td>' + (r.http_status ?? "-") + '</td>' +
        '<td>' + (r.ms ?? "-") + '</td>' +
        '<td class="muted">' + err + '</td>' +
      '</tr>';
    }).join("");

    console.log('Generated HTML:', html.substring(0, 200) + '...');

    if (prepend) {
      tbody.insertAdjacentHTML("afterbegin", html);
    } else {
      tbody.insertAdjacentHTML("beforeend", html);
    }
    
    console.log('After insert, tbody children count:', tbody.children.length);

    // 커서 갱신
    const tsArr = Array.from(tbody.querySelectorAll("tr")).map(tr => tr.getAttribute("data-ts"));
    tsArr.sort(); // ISO8601이므로 사전순=시간순(오름차순)
    oldestTs = tsArr[0];
    newestTs = tsArr[tsArr.length - 1];

    // 최대 행 수 초과 시, 오래된 하단 행부터 제거
    const rowsAll = tbody.querySelectorAll('tr');
    if (rowsAll.length > MAX_ROWS) {
      const toRemove = rowsAll.length - MAX_ROWS;
      for (let i = 0; i < toRemove; i++) {
        const last = tbody.lastElementChild;
        if (last) tbody.removeChild(last);
      }
      // 제거 후 커서 재계산
      const tsArr2 = Array.from(tbody.querySelectorAll("tr")).map(tr => tr.getAttribute("data-ts")).sort();
      oldestTs = tsArr2[0];
      newestTs = tsArr2[tsArr2.length - 1];
    }
  }

  // 최초 로드
  async function initialLoad() {
    console.log('initialLoad started');
    const res = await fetch("/logs?limit=500", { cache: "no-store" });
    const rows = await res.json();
    console.log('Fetched rows:', rows.length);
    renderRows(rows, { prepend: false });
    
    // 초기 통계 업데이트 (DB 실제 카운팅)
    const countRes = await fetch("/count", { cache: "no-store" });
    const counts = await countRes.json();
    updateStatisticsFromCounts(counts);
    
    console.log('initialLoad completed');
  }

  // 아래로 스크롤 시 과거 더 불러오기
  async function loadMore() {
    if (loadingMore || !oldestTs) return;
    loadingMore = true;
    try {
      loadMoreBtn.disabled = true;
      const res = await fetch(\`/logs?before=\${encodeURIComponent(oldestTs)}&limit=60\`, { cache: "no-store" });
      const rows = await res.json();
      if (!rows || rows.length === 0) {
        // 더 이상 불러올 데이터 없음
        endIndicator.style.display = 'inline';
      } else {
        renderRows(rows, { prepend: false });
        // 여전히 더 있을 수 있으니 버튼 활성화 유지
        loadMoreBtn.disabled = false;
        // 더 불러온 데이터 로드 후 통계 업데이트
        const currentRows = Array.from(tbody.querySelectorAll('tr')).map(tr => {
          const ts = tr.getAttribute('data-ts');
          const okCell = tr.cells[1];
          const ok = okCell.textContent === 'OK' ? 1 : 0;
          return { ts, ok };
        });
        updateStatistics(currentRows);
      }
    } finally {
      loadingMore = false;
    }
  }

// 60초마다 새로운 로그 위로 쌓기
  let sec = 60;
  async function loadNew() {
    // 날짜 필터 적용 중에는 자동 새로고침 중지
    if (startDateInput.value || endDateInput.value) return;
    if (!newestTs) return;
    const res = await fetch('/logs?after=' + encodeURIComponent(newestTs) + '&limit=200', { cache: "no-store" });
    const rows = await res.json();
    // 서버는 DESC로 주니 최신이 위에 오도록 역순으로 prepend
    renderRows(rows.reverse(), { prepend: true });
    
    // 새로운 데이터 로드 후 DB 실제 카운팅으로 통계 업데이트
    const countRes = await fetch("/count", { cache: "no-store" });
    const counts = await countRes.json();
    updateStatisticsFromCounts(counts);
  }
  function tick() {
    sec--;
    if (sec <= 0) { sec = 60; loadNew(); }
    countdownEl.textContent = sec;
  }
  setInterval(tick, 1000);

  // 날짜 필터 관련 요소
  const startDateInput = document.getElementById('startDate');
  const endDateInput = document.getElementById('endDate');
  const applyFilterBtn = document.getElementById('applyFilter');
  const clearFilterBtn = document.getElementById('clearFilter');
  const totalCountEl = document.getElementById('totalCount');
  const okCountEl = document.getElementById('okCount');
  const failCountEl = document.getElementById('failCount');

  // 날짜 필터 적용 함수
  async function applyDateFilter() {
    const startDate = startDateInput.value;
    const endDate = endDateInput.value;
    
    console.log('applyDateFilter called with:', { startDate, endDate });
    
    // 날짜 범위에 맞는 데이터 로드 (KST 기준)
    // 표시 요구사항: 화면에는 최대 1000행만 표시
    let url = '/logs?limit=1000';
    let countUrl = '/count'; // 통계를 위한 카운팅 API

    const qs = [];
    if (startDate) {
      // KST(Asia/Seoul) 기준 경계값을 확정적으로 생성: '+09:00' 오프셋을 명시해 UTC로 변환
      const startISO = new Date(startDate + 'T00:00:00.000+09:00').toISOString();
      qs.push('after=' + encodeURIComponent(startISO));
    }
    if (endDate) {
      const endISO = new Date(endDate + 'T23:59:59.999+09:00').toISOString();
      qs.push('before=' + encodeURIComponent(endISO));
    }
    if (qs.length) {
      url += '&' + qs.join('&');
      countUrl += '?' + qs.join('&');
    }
    
    console.log('Fetching URL:', url);
    console.log('Count URL:', countUrl);
    
    // 디버깅을 위해 SQL 쿼리 확인
    const debugUrl = url + '&debug=1';
    console.log('Debug URL:', debugUrl);
    const debugRes = await fetch(debugUrl);
    const debugInfo = await debugRes.json();
    console.log('Debug info:', debugInfo);
    
    // 실제 데이터 로드
    const res = await fetch(url, { cache: "no-store" });
    const rows = await res.json();
    
    // 정확한 통계 카운팅
    const countRes = await fetch(countUrl, { cache: "no-store" });
    const counts = await countRes.json();
    
    console.log('Filtered rows received:', rows.length);
    console.log('Actual counts:', counts);
    
    if (rows.length > 0) {
      console.log('First row date:', rows[0].ts);
      console.log('Last row date:', rows[rows.length - 1].ts);
      
      // 날짜 범위 확인 (KST 기준)
      const firstDate = new Date(rows[0].ts);
      const lastDate = new Date(rows[rows.length - 1].ts);
      
      let startDateObj, endDateObj;
      if (startDate) startDateObj = new Date(startDate + 'T00:00:00.000+09:00');
      if (endDate)   endDateObj   = new Date(endDate   + 'T23:59:59.999+09:00');
      
      console.log('Date range check (KST):');
      console.log('  Start filter (KST):', startDate ? startDate + ' 00:00:00' : 'N/A');
      console.log('  End filter (KST):', endDate ? endDate + ' 23:59:59' : 'N/A');
      console.log('  Start filter (UTC):', startDateObj ? startDateObj.toISOString() : 'N/A');
      console.log('  End filter (UTC):', endDateObj ? endDateObj.toISOString() : 'N/A');
      console.log('  First row (UTC):', firstDate.toISOString());
      console.log('  Last row (UTC):', lastDate.toISOString());
      console.log('  First in KST range:', !startDateObj || firstDate >= startDateObj);
      console.log('  Last in KST range:', !endDateObj || lastDate <= endDateObj);
    }
    
    // 테이블 비우고 새로운 데이터로 채우기
    tbody.innerHTML = '';
    renderRows(rows, { prepend: false });
    
    // 정확한 통계 업데이트 (실제 DB 카운팅 기준)
    updateStatisticsFromCounts(counts);
    
    // 더 불러오기 버튼 숨기기 (필터링 시에는 전체 데이터를 한 번에 보여줌)
    loadMoreBtn.style.display = 'none';
    endIndicator.style.display = 'inline';
    
    // 결과가 5000개 이상이면 제한되었다는 메시지 표시
    if (rows.length >= 1000) {
      endIndicator.textContent = '화면에 최대 1000개 표시 (실제 총 ' + counts.total + '건)';
    } else {
      endIndicator.textContent = rows.length === 0 ? '해당 기간의 로그가 없습니다' : '마지막 로그까지 불러왔습니다';
    }
  }

  // 통계 업데이트 함수 (화면에 표시된 데이터 기준)
  function updateStatistics(rows) {
    const totalCount = rows.length;
    const okCount = rows.filter(r => r.ok === 1).length;
    const failCount = rows.filter(r => r.ok === 0).length;
    
    totalCountEl.textContent = totalCount;
    okCountEl.textContent = okCount;
    failCountEl.textContent = failCount;
  }

  // 통계 업데이트 함수 (DB 실제 카운팅 기준)
  function updateStatisticsFromCounts(counts) {
    totalCountEl.textContent = counts.total;
    okCountEl.textContent = counts.ok;
    failCountEl.textContent = counts.fail;
  }

  // 날짜 필터 초기화 함수
  async function clearDateFilter() {
    startDateInput.value = '';
    endDateInput.value = '';
    loadMoreBtn.style.display = 'inline-block';
    endIndicator.style.display = 'none';
    
    // 초기 데이터 다시 로드
    await initialLoad();
  }

  // 오늘 날짜로 필터 설정 (KST 기준)
  // (요청에 따라 오늘/어제 빠른 설정 버튼 및 관련 함수 제거)

  // 날짜 필터 이벤트 리스너
  applyFilterBtn.addEventListener('click', applyDateFilter);
  clearFilterBtn.addEventListener('click', clearDateFilter);
  
  // Enter 키로 필터 적용
  startDateInput.addEventListener('keypress', (e) => {
    if (e.key === 'Enter') applyDateFilter();
  });
  endDateInput.addEventListener('keypress', (e) => {
    if (e.key === 'Enter') applyDateFilter();
  });

  // '더 불러오기' 버튼으로 수동 페이징
  loadMoreBtn.addEventListener('click', () => {
    if (!endIndicator.style.display || endIndicator.style.display === 'none') {
      loadMore();
    }
  });

  initialLoad();
</script>
</body>
</html>`;
      return new Response(html, {
        headers: { "content-type": "text/html; charset=utf-8", "cache-control": "no-store" },
      });
    }

    // -----------------------
    // API-log HTML (Neon)
    // -----------------------
    if (path === "/api-log") {
      const html = `<!doctype html>
<html lang="ko">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>답변 처리 로그</title>
  <link rel="icon" href="data:;base64,iVBORw0KGgo=" />
  <style>
    body { font-family: ui-sans-serif, system-ui, -apple-system, Segoe UI, Roboto, Noto Sans, Helvetica, Arial; margin: 20px; }
    .wrap { max-width: 1100px; margin: 0 auto; }
    .header { display:flex; justify-content:space-between; align-items:center; margin-bottom:12px; gap:12px; flex-wrap:wrap; }
    .muted { color:#6b7280; }
    .mono { font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", "Courier New", monospace; }
    table { border-collapse:collapse; width:100%; font-size:14px; }
    th, td { border-bottom:1px solid #e5e7eb; padding:8px; text-align:left; vertical-align:top; }
    th { background:#f9fafb; position:sticky; top:0; }
    .ok { color:#16a34a; font-weight:600; }
    .fail { color:#dc2626; font-weight:600; }
    td.question { white-space:normal; word-break:break-word; }
    #sentinel { height:1px; visibility:hidden; }
    /* 버튼 스타일 - 서버 로그와 동일한 공통 규칙 */
    button { padding:6px 10px; border:1px solid #cbd5e1; background:#fff; border-radius:6px; cursor:pointer; }
    button[disabled] { opacity:0.5; cursor:not-allowed; }
    /* 날짜 필터 & 통계 */
    .filter-section { background:#f8fafc; padding:16px; border-radius:8px; margin-bottom:16px; border:1px solid #e2e8f0; }
    .filter-row { display:flex; gap:12px; align-items:center; flex-wrap:wrap; margin-bottom:12px; }
    .filter-group { display:flex; align-items:center; gap:8px; }
    .filter-group label { font-weight:500; color:#374151; }
    input[type="date"] { padding:6px 8px; border:1px solid #d1d5db; border-radius:4px; font-size:14px; }
    .stats { display:flex; gap:20px; align-items:center; font-weight:500; }
    .stat-item { display:flex; align-items:center; gap:6px; }
    .stat-value { font-weight:600; color:#1f2937; }
    .stat-ok { color:#16a34a; }
    .stat-fail { color:#dc2626; }
  </style>
</head>
<body>
  <div class="wrap">
    <div class="header">
      <h1 style="margin:0">답변 처리 로그</h1>
      <div class="muted">자동 새로고침: <span id="countdown">60</span>s</div>
    </div>

    <!-- 날짜 필터 섹션 -->
    <div class="filter-section">
      <div class="filter-row">
        <div class="filter-group">
          <label for="startDate">시작일:</label>
          <input type="date" id="startDate" value="">
        </div>
        <div class="filter-group">
          <label for="endDate">종료일:</label>
          <input type="date" id="endDate" value="">
        </div>
        <button id="applyFilter">적용</button>
        <button id="clearFilter">초기화</button>
      </div>
      <div class="stats">
        <div class="stat-item">
          <span>총 건수:</span>
          <span class="stat-value" id="totalCount">0</span>
        </div>
        <div class="stat-item">
          <span class="stat-ok">OK:</span>
          <span class="stat-ok stat-value" id="okCount">0</span>
        </div>
        <div class="stat-item">
          <span class="stat-fail">FAIL:</span>
          <span class="stat-fail stat-value" id="failCount">0</span>
        </div>
      </div>
    </div>

    <table id="tbl">
      <thead>
        <tr>
          <th style="width:210px">시간</th>
          <th>질문</th>
          <th style="width:80px">결과</th>
          <th style="width:80px">Status</th>
          <th style="width:90px">처리(ms)</th>
          <th style="width:260px">에러</th>
        </tr>
      </thead>
      <tbody></tbody>
    </table>
    <div id="sentinel"></div>
  </div>

  <script>
    const tbody = document.querySelector('#tbl tbody');
    const countdownEl = document.getElementById('countdown');

    // KST 포맷터
    const dtf = new Intl.DateTimeFormat('ko-KR', {
      year:'numeric', month:'2-digit', day:'2-digit', weekday:'short',
      hour:'2-digit', minute:'2-digit', second:'2-digit',
      hour12:false, timeZone:'Asia/Seoul'
    });
    function formatTs(iso){
      const d = new Date(iso); return isNaN(d) ? iso : dtf.format(d);
    }
    function escapeHtml(s){
      s = String(s || '');
      return s.replace(/[&<>"']/g, function(ch){
        switch (ch){
          case '&': return '&amp;';
          case '<': return '&lt;';
          case '>': return '&gt;';
          case '"': return '&quot;';
          case "'": return '&#39;';
          default: return ch;
        }
      });
    }

    let newestTs = null;
    let oldestTs = null;
    let loading = false;
    const MAX_ROWS = 1000;

    // 날짜 필터 제어 (함수에서 참조하므로 먼저 선언)
    const startDateInput = document.getElementById('startDate');
    const endDateInput = document.getElementById('endDate');
    const applyFilterBtn = document.getElementById('applyFilter');
    const clearFilterBtn = document.getElementById('clearFilter');
    const totalCountEl = document.getElementById('totalCount');
    const okCountEl = document.getElementById('okCount');
    const failCountEl = document.getElementById('failCount');
    function updateStatisticsFromCounts(counts){
      totalCountEl.textContent = counts.total;
      okCountEl.textContent = counts.ok;
      failCountEl.textContent = counts.fail;
    }

    function renderRows(rows, opts){
      opts = opts || {}; const prepend = opts.prepend === true;
      if (!rows || rows.length === 0) return;
      const html = rows.map(function(r){
        const cls = r.ok ? 'ok' : 'fail';
        const err = r.error ? escapeHtml(r.error) : '';
        const q = r.question ? escapeHtml(r.question) : '';
        return '<tr data-ts="' + r.ts + '">' +
          '<td><span class="mono" title="' + r.ts + '">' + formatTs(r.ts) + '</span></td>' +
          '<td class="question">' + q + '</td>' +
          '<td class="' + cls + '">' + (r.ok ? 'OK' : 'FAIL') + '</td>' +
          '<td>' + (r.status ?? '-') + '</td>' +
          '<td>' + (r.ms ?? '-') + '</td>' +
          '<td class="muted">' + err + '</td>' +
        '</tr>';
      }).join('');
      tbody.insertAdjacentHTML(prepend ? 'afterbegin' : 'beforeend', html);

      const tsArr = Array.from(tbody.querySelectorAll('tr')).map(tr => tr.getAttribute('data-ts')).sort();
      oldestTs = tsArr[0];
      newestTs = tsArr[tsArr.length - 1];

      // 표시 제한
      const rowsAll = tbody.querySelectorAll('tr');
      if (rowsAll.length > MAX_ROWS){
        const toRemove = rowsAll.length - MAX_ROWS;
        for (let i=0; i<toRemove; i++){
          const last = tbody.lastElementChild; if (last) tbody.removeChild(last);
        }
        const tsArr2 = Array.from(tbody.querySelectorAll('tr')).map(tr => tr.getAttribute('data-ts')).sort();
        oldestTs = tsArr2[0];
        newestTs = tsArr2[tsArr2.length - 1];
      }
    }

    async function initialLoad(){
      try {
        console.log('[api-log] initialLoad start');
        const res = await fetch('/api-log/logs?limit=1000', { cache: 'no-store' });
        if (!res.ok){
          console.error('[api-log] /api-log/logs failed', res.status, await res.text());
          return;
        }
        const rows = await res.json();
        console.log('[api-log] rows fetched:', rows.length);
        renderRows(rows);
        if (rows.length === 0){
          tbody.insertAdjacentHTML('beforeend', '<tr><td colspan="6" class="muted">해당 기간의 로그가 없습니다</td></tr>');
        }
        const cRes = await fetch('/api-log/count', { cache: 'no-store' });
        if (!cRes.ok){
          console.error('[api-log] /api-log/count failed', cRes.status, await cRes.text());
          return;
        }
        const counts = await cRes.json();
        console.log('[api-log] counts:', counts);
        updateStatisticsFromCounts(counts);
      } catch (e){
        console.error('[api-log] initialLoad error', e);
      }
    }

    async function loadMore(){
      if (loading || !oldestTs || startDateInput.value || endDateInput.value) return;
      loading = true;
      try {
        const res = await fetch('/api-log/logs?before=' + encodeURIComponent(oldestTs) + '&limit=60', { cache: 'no-store' });
        if (!res.ok){
          console.error('[api-log] loadMore failed', res.status, await res.text());
          return;
        }
        const rows = await res.json();
        console.log('[api-log] loadMore rows:', rows.length);
        renderRows(rows);
      } finally { loading = false; }
    }

    async function loadNew(){
      if (startDateInput.value || endDateInput.value) return;
      if (!newestTs) return;
      try {
        const res = await fetch('/api-log/logs?after=' + encodeURIComponent(newestTs) + '&limit=200', { cache: 'no-store' });
        if (!res.ok){
          console.error('[api-log] loadNew failed', res.status, await res.text());
          return;
        }
        const rows = await res.json();
        console.log('[api-log] loadNew rows:', rows.length);
        renderRows(rows.reverse(), { prepend: true });
        const cRes = await fetch('/api-log/count', { cache: 'no-store' });
        if (!cRes.ok){
          console.error('[api-log] count refresh failed', cRes.status, await cRes.text());
          return;
        }
        const counts = await cRes.json();
        updateStatisticsFromCounts(counts);
      } catch (e){
        console.error('[api-log] loadNew error', e);
      }
    }

    let sec = 60;
    function tick(){ sec--; if (sec<=0){ sec=60; loadNew(); } countdownEl.textContent = sec; }
    setInterval(tick, 1000);

    const io = new IntersectionObserver(es => es.forEach(e => e.isIntersecting && loadMore()), { root: null, rootMargin: '800px 0px' });
    io.observe(document.getElementById('sentinel'));

    async function applyDateFilter(){
      const startDate = startDateInput.value;
      const endDate = endDateInput.value;
      let url = '/api-log/logs?limit=1000';
      let countUrl = '/api-log/count';
      const qs = [];
      if (startDate){
        const startISO = new Date(startDate + 'T00:00:00.000+09:00').toISOString();
        qs.push('after=' + encodeURIComponent(startISO));
      }
      if (endDate){
        const endISO = new Date(endDate + 'T23:59:59.999+09:00').toISOString();
        qs.push('before=' + encodeURIComponent(endISO));
      }
      if (qs.length){ url += '&' + qs.join('&'); countUrl += '?' + qs.join('&'); }

      console.log('[api-log] applyDateFilter urls:', url, countUrl);
      const res = await fetch(url, { cache: 'no-store' });
      if (!res.ok){
        console.error('[api-log] filter logs failed', res.status, await res.text());
        return;
      }
      const rows = await res.json();
      tbody.innerHTML = '';
      renderRows(rows);
      const cRes = await fetch(countUrl, { cache: 'no-store' });
      if (!cRes.ok){
        console.error('[api-log] filter count failed', cRes.status, await cRes.text());
        return;
      }
      const counts = await cRes.json();
      updateStatisticsFromCounts(counts);
    }

    async function clearDateFilter(){
      startDateInput.value = '';
      endDateInput.value = '';
      tbody.innerHTML = '';
      await initialLoad();
    }
    applyFilterBtn.addEventListener('click', applyDateFilter);
    clearFilterBtn.addEventListener('click', clearDateFilter);
    startDateInput.addEventListener('keypress', function(e){ if (e.key === 'Enter') applyDateFilter(); });
    endDateInput.addEventListener('keypress', function(e){ if (e.key === 'Enter') applyDateFilter(); });

    initialLoad();
  </script>
</body>
</html>`;
      return new Response(html, {
        headers: { "content-type": "text/html; charset=utf-8", "cache-control": "no-store" },
      });
    }

    // 루트는 server-log로 리다이렉트
    if (path === "/index.html") {
      return Response.redirect(new URL("/server-log", url).toString(), 302);
    }

    return new Response("Not Found", { status: 404 });
  },
};