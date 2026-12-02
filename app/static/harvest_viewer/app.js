/* 多源情报与社媒采集数据浏览台前端逻辑（零外部依赖 ES6） */
(() => {
  "use strict";

  const state = {
    view: "feed",
    group: "",
    source: "",
    subSource: "",
    category: "",
    q: "",
    hours: "24",
    hasImage: false,
    enrichedOnly: false,
    excludeVideo: false,
    sort: "publish_time",
    page: 1,
    pageSize: 30,
    overview: null,
    overviewHours: "0",
    expandedSources: new Set(["rss", "telegram", "newsnow"]),
    items: [],
    selectedKey: "",
    detailImages: [],
    lightboxIndex: 0,
    pollTimer: null,
  };

  const els = {
    modeTabs: document.querySelectorAll(".mode-tab"),
    groupPills: document.querySelectorAll(".group-pill"),
    viewFeed: document.getElementById("view-feed"),
    viewOverview: document.getElementById("view-overview"),
    statTotal: document.getElementById("stat-total"),
    stat24h: document.getElementById("stat-24h"),
    statImg: document.getElementById("stat-img"),
    statExt: document.getElementById("stat-ext"),
    searchInput: document.getElementById("search-input"),
    btnRefresh: document.getElementById("btn-refresh"),
    btnOpenConfig: document.getElementById("btn-open-config"),
    btnClearSource: document.getElementById("btn-clear-source"),
    sourceTree: document.getElementById("source-tree"),
    filterHours: document.getElementById("filter-hours"),
    filterCategory: document.getElementById("filter-category"),
    filterSort: document.getElementById("filter-sort"),
    filterHasImage: document.getElementById("filter-has-image"),
    filterEnriched: document.getElementById("filter-enriched"),
    filterExcludeVideo: document.getElementById("filter-exclude-video"),
    btnResetFilters: document.getElementById("btn-reset-filters"),
    resultCounter: document.getElementById("result-counter"),
    activeCrumb: document.getElementById("active-crumb"),
    feedList: document.getElementById("feed-list"),
    btnPrevPage: document.getElementById("btn-prev-page"),
    btnNextPage: document.getElementById("btn-next-page"),
    pageInfo: document.getElementById("page-info"),
    detailPane: document.getElementById("detail-pane"),
    overviewHours: document.getElementById("overview-hours"),
    overviewCards: document.getElementById("overview-cards"),
    overviewTbody: document.getElementById("overview-tbody"),
    configModal: document.getElementById("config-modal"),
    btnCloseConfig: document.getElementById("btn-close-config"),
    singleSourceTriggers: document.getElementById("single-source-triggers"),
    harvestStatusBox: document.getElementById("harvest-status-box"),
    configSections: document.getElementById("config-sections"),
    lightbox: document.getElementById("lightbox"),
    lightboxImg: document.getElementById("lightbox-img"),
    lightboxCaption: document.getElementById("lightbox-caption"),
    lightboxClose: document.getElementById("lightbox-close"),
    lightboxPrev: document.getElementById("lightbox-prev"),
    lightboxNext: document.getElementById("lightbox-next"),
  };

  function escapeHtml(raw) {
    return String(raw == null ? "" : raw)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  function safeUrl(raw) {
    const s = String(raw || "").trim();
    if (!s) return "";
    if (s.startsWith("/media/") || s.startsWith("/static/")) return s;
    try {
      const u = new URL(s);
      if (u.protocol === "http:" || u.protocol === "https:") return u.href;
    } catch (_) {
      return "";
    }
    return "";
  }

  function formatNumber(n) {
    const v = Number(n || 0);
    if (v >= 1_000_000) return `${(v / 1_000_000).toFixed(1)}M`;
    if (v >= 10_000) return `${(v / 10_000).toFixed(1)}w`;
    return v.toLocaleString("en-US");
  }

  function formatMoney(v) {
    const num = Number(v || 0);
    if (num >= 1_000_000) return `$${(num / 1_000_000).toFixed(2)}M`;
    if (num >= 1_000) return `$${(num / 1_000).toFixed(1)}K`;
    return `$${num.toFixed(0)}`;
  }

  function formatExactTime(ts) {
    const n = Number(ts || 0);
    if (!n) return "-";
    const d = new Date(n * 1000);
    const pad = (x) => String(x).padStart(2, "0");
    return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
  }

  function formatRelativeTime(ts, nowTs) {
    const n = Number(ts || 0);
    if (!n) return "-";
    const ref = Number(nowTs || Math.floor(Date.now() / 1000));
    const diff = Math.max(0, ref - n);
    if (diff < 60) return `${diff}秒前`;
    if (diff < 3600) return `${Math.floor(diff / 60)}分钟前`;
    if (diff < 86400) return `${Math.floor(diff / 3600)}小时前`;
    return `${Math.floor(diff / 86400)}天前`;
  }

  async function apiGet(url) {
    const resp = await fetch(url);
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    return resp.json();
  }

  function switchView(view) {
    state.view = view;
    els.modeTabs.forEach((btn) => {
      btn.classList.toggle("active", btn.dataset.view === view);
    });
    els.viewFeed.classList.toggle("hidden", view !== "feed");
    els.viewOverview.classList.toggle("hidden", view !== "overview");
    if (view === "overview") {
      loadOverview(Number(state.overviewHours || 0), true);
    }
  }

  async function loadOverview(hours = 0, renderOverviewTab = false) {
    try {
      const data = await apiGet(`/api/overview?hours=${encodeURIComponent(hours)}`);
      if (!renderOverviewTab) {
        state.overview = data;
        renderSummaryBar(data);
        renderCategoryOptions(data.categories || []);
        renderSourceTree(data.sources || []);
      }
      if (state.view === "overview" || renderOverviewTab) {
        renderOverviewTable(data);
      }
    } catch (err) {
      els.sourceTree.innerHTML = `<div class="loading-state">加载总览失败: ${escapeHtml(err.message)}</div>`;
    }
  }

  function renderSummaryBar(data) {
    const s = (data && data.summary) || {};
    els.statTotal.textContent = formatNumber(s.total_docs);
    els.stat24h.textContent = formatNumber(s.recent_24h);
    els.statImg.textContent = formatNumber(s.with_image);
    els.statExt.textContent = formatNumber(s.enriched);
  }

  function renderCategoryOptions(categories) {
    const prev = state.category;
    const opts = ['<option value="">全部分类</option>'];
    for (const c of categories) {
      const cat = String(c.category || "");
      if (!cat) continue;
      opts.push(`<option value="${escapeHtml(cat)}">${escapeHtml(cat)} (${c.count})</option>`);
    }
    els.filterCategory.innerHTML = opts.join("");
    els.filterCategory.value = prev;
  }

  function renderSourceTree(sources) {
    const newsSources = sources.filter((s) => s.group === "fast_news" || s.group === "broad_news");
    const socialSources = sources.filter((s) => s.group === "social" || (s.group !== "fast_news" && s.group !== "broad_news"));

    const renderGroup = (title, list) => {
      if (!list.length) return "";
      const nodes = list.map((src) => {
        const isActive = state.source === src.source && !state.subSource;
        const hasSubs = Array.isArray(src.sub_sources) && src.sub_sources.length > 0;
        const expanded = state.expandedSources.has(src.source) || state.source === src.source;
        const subRows = hasSubs && expanded
          ? `<div class="sub-list">${src.sub_sources.map((sub) => {
              const subActive = state.source === src.source && state.subSource === sub.id;
              return `
                <div class="sub-row ${subActive ? "active" : ""}" data-source="${escapeHtml(src.source)}" data-sub="${escapeHtml(sub.id)}" title="${escapeHtml(sub.name)}">
                  <span class="sub-name">${escapeHtml(sub.name)}</span>
                  <span class="count-pill">${sub.count}</span>
                </div>
              `;
            }).join("")}</div>`
          : "";

        return `
          <div class="source-node">
            <div class="source-row ${isActive ? "active" : ""}" data-source="${escapeHtml(src.source)}">
              <div class="source-row-left">
                <span class="source-dot" style="background:${escapeHtml(src.color)}"></span>
                <span class="source-name">${escapeHtml(src.label)}</span>
              </div>
              <div class="source-row-right">
                <span class="count-pill" title="总条数 / 24h条数">${src.total}${src.recent_24h ? ` · ${src.recent_24h}新` : ""}</span>
                ${hasSubs ? `<button type="button" class="expand-btn" data-toggle="${escapeHtml(src.source)}" title="展开子源">${expanded ? "▾" : "▸"}</button>` : ""}
              </div>
            </div>
            ${subRows}
          </div>
        `;
      }).join("");
      return `<div class="tree-section-label">${escapeHtml(title)}</div>${nodes}`;
    };

    els.sourceTree.innerHTML =
      renderGroup("突发新闻源", newsSources) + renderGroup("社媒与社区源", socialSources);
  }

  function renderActiveCrumb() {
    const parts = [];
    if (state.group) parts.push(`分组: ${state.group}`);
    if (state.source) parts.push(`来源: ${state.source}`);
    if (state.subSource) parts.push(`子频道: ${state.subSource}`);
    if (state.category) parts.push(`分类: ${state.category}`);
    if (state.q) parts.push(`关键词: "${state.q}"`);

    if (!parts.length) {
      els.activeCrumb.classList.add("hidden");
      els.activeCrumb.innerHTML = "";
      return;
    }
    els.activeCrumb.classList.remove("hidden");
    els.activeCrumb.innerHTML = `
      <span>当前筛选：${escapeHtml(parts.join(" · "))}</span>
      <button type="button" class="link-btn" id="btn-clear-crumb">清除</button>
    `;
    const btn = document.getElementById("btn-clear-crumb");
    if (btn) {
      btn.addEventListener("click", () => {
        state.group = "";
        state.source = "";
        state.subSource = "";
        state.category = "";
        state.q = "";
        els.searchInput.value = "";
        els.filterCategory.value = "";
        syncGroupPills();
        if (state.overview) renderSourceTree(state.overview.sources || []);
        loadPosts(1);
      });
    }
  }

  function syncGroupPills() {
    els.groupPills.forEach((btn) => {
      btn.classList.toggle("active", (btn.dataset.group || "") === state.group);
    });
  }

  async function loadPosts(page = 1) {
    state.page = page;
    renderActiveCrumb();
    els.feedList.innerHTML = '<div class="loading-state">正在查询帖子...</div>';

    const params = new URLSearchParams({
      page: String(state.page),
      page_size: String(state.pageSize),
      sort: state.sort,
      hours: state.hours,
    });
    if (state.source) params.set("source", state.source);
    if (state.group) params.set("group", state.group);
    if (state.subSource) params.set("sub_source", state.subSource);
    if (state.category) params.set("category", state.category);
    if (state.q) params.set("q", state.q);
    if (state.hasImage) params.set("has_image", "1");
    if (state.enrichedOnly) params.set("enriched_only", "1");
    if (state.excludeVideo) params.set("exclude_video", "1");

    try {
      const data = await apiGet(`/api/posts?${params.toString()}`);
      state.items = data.items || [];
      renderFeedList(data);
    } catch (err) {
      els.feedList.innerHTML = `<div class="loading-state">查询失败: ${escapeHtml(err.message)}</div>`;
    }
  }

  function renderFeedList(data) {
    const items = data.items || [];
    const nowTs = data.server_time_ts;
    els.resultCounter.textContent = `命中 ${formatNumber(data.total)} 条`;
    els.pageInfo.textContent = `第 ${data.page} / ${data.total_pages} 页`;
    els.btnPrevPage.disabled = data.page <= 1;
    els.btnNextPage.disabled = data.page >= data.total_pages;

    if (!items.length) {
      els.feedList.innerHTML = '<div class="loading-state">当前筛选条件下暂无数据，请尝试放宽时间窗口或重置筛选。</div>';
      return;
    }

    els.feedList.innerHTML = items.map((item) => {
      const key = `${item.source}:${item.post_id}`;
      const isSelected = state.selectedKey === key;
      const thumbUrl = safeUrl(item.cover_src);
      const hi = item.highlights || {};
      const eng = item.engagement || {};

      const badges = [];
      if (item.has_external_article) badges.push(`<span class="mini-badge ext">外链全文 ${item.external_len ? formatNumber(item.external_len) + "字" : ""}</span>`);
      if (item.image_count > 0) badges.push(`<span class="mini-badge">🖼 ${item.image_count}图</span>`);
      if (item.comment_count > 0) badges.push(`<span class="mini-badge">💬 ${item.comment_count}评</span>`);
      if (hi.rank_in_feed) badges.push(`<span class="mini-badge hot">热榜 #${hi.rank_in_feed}</span>`);
      if (hi.score) badges.push(`<span class="mini-badge hot">重要度 ${hi.score}</span>`);
      if (hi.volume_24h) badges.push(`<span class="mini-badge hot">24h ${formatMoney(hi.volume_24h)}</span>`);
      if (hi.heat_info) badges.push(`<span class="mini-badge">${escapeHtml(hi.heat_info)}</span>`);
      if (eng.view_count > 0) badges.push(`<span class="mini-badge">👁 ${formatNumber(eng.view_count)}</span>`);
      if (eng.like_count > 0) badges.push(`<span class="mini-badge">👍 ${formatNumber(eng.like_count)}</span>`);
      if (eng.viral_score > 0) badges.push(`<span class="mini-badge">分 ${eng.viral_score}</span>`);
      if (item.has_video) badges.push('<span class="mini-badge video">🎬 视频</span>');
      badges.push(`<span class="mini-badge">${item.text_len}字</span>`);

      const titleHtml = item.title
        ? `<h4 class="card-title">${escapeHtml(item.title)}</h4>`
        : "";
      const thumbHtml = thumbUrl
        ? `<img class="card-thumb" src="${escapeHtml(thumbUrl)}" alt="缩略图" loading="lazy" onerror="this.style.display='none'" />`
        : "";

      return `
        <article class="feed-card ${isSelected ? "selected" : ""}" data-source="${escapeHtml(item.source)}" data-post-id="${escapeHtml(item.post_id)}">
          <div class="card-top">
            <div class="card-source-wrap">
              <span class="source-badge" style="background:${escapeHtml(item.source_color)}">${escapeHtml(item.source_short)}</span>
              <span class="sub-badge">${escapeHtml(item.sub_source_name || item.author_name)}</span>
            </div>
            <span class="card-time" title="${escapeHtml(formatExactTime(item.publish_time))}">${escapeHtml(formatRelativeTime(item.publish_time, nowTs))} · ${escapeHtml(formatExactTime(item.publish_time).slice(5))}</span>
          </div>
          <div class="card-body-wrap">
            <div class="card-text-col">
              ${titleHtml}
              <p class="card-snippet">${escapeHtml(item.snippet || "(无摘要正文)")}</p>
            </div>
            ${thumbHtml}
          </div>
          <div class="card-badges">${badges.join("")}</div>
        </article>
      `;
    }).join("");
  }

  async function selectPost(source, postId) {
    const key = `${source}:${postId}`;
    state.selectedKey = key;
    document.querySelectorAll(".feed-card").forEach((el) => {
      el.classList.toggle("selected", el.dataset.source === source && el.dataset.postId === postId);
    });
    els.detailPane.innerHTML = '<div class="loading-state">正在加载帖子全文与媒体详情...</div>';
    try {
      const detail = await apiGet(`/api/posts/${encodeURIComponent(source)}/${encodeURIComponent(postId)}`);
      renderPostDetail(detail);
    } catch (err) {
      els.detailPane.innerHTML = `<div class="loading-state">详情加载失败: ${escapeHtml(err.message)}</div>`;
    }
  }

  function renderPostDetail(d) {
    const originUrl = safeUrl(d.url);
    const author = d.author || {};
    const eng = d.engagement || {};
    const pextra = d.platform_extra || {};
    state.detailImages = (d.images || []).filter((m) => safeUrl(m.src));

    const kpis = [];
    if (author.followers_count) kpis.push(["频道订阅 / 粉丝", formatNumber(author.followers_count)]);
    if (eng.view_count) kpis.push(["阅读量", formatNumber(eng.view_count)]);
    if (eng.like_count) kpis.push(["点赞数", formatNumber(eng.like_count)]);
    if (eng.comment_count || (d.comments && d.comments.length)) kpis.push(["评论数", formatNumber(Math.max(eng.comment_count || 0, (d.comments || []).length))]);
    if (eng.share_count) kpis.push(["转发分享", formatNumber(eng.share_count)]);
    if (eng.quote_count) kpis.push(["引用数", formatNumber(eng.quote_count)]);
    if (eng.bookmark_count) kpis.push(["收藏数", formatNumber(eng.bookmark_count)]);
    if (eng.viral_score) kpis.push(["综合热度分", String(eng.viral_score)]);
    if (eng.views_per_hour) kpis.push(["每小时浏览增速", `${formatNumber(eng.views_per_hour)}/h`]);
    if (eng.likes_per_hour) kpis.push(["每小时点赞增速", `${formatNumber(eng.likes_per_hour)}/h`]);
    if (eng.poll_count) kpis.push(["复抓次数", `${eng.poll_count} 次`]);
    if (pextra.rank_in_feed) kpis.push(["热榜排名", `#${pextra.rank_in_feed}`]);
    if (pextra.score != null) kpis.push(["重要度 Score", String(pextra.score)]);
    if (pextra.volume_24h != null) kpis.push(["24h 成交额", formatMoney(pextra.volume_24h)]);
    if (pextra.liquidity != null) kpis.push(["盘口流动性", formatMoney(pextra.liquidity)]);
    kpis.push(["正文总字数", `${String(d.raw_text || "").length} 字`]);

    const kpiHtml = kpis.length
      ? `<div class="kpi-strip">${kpis.map(([k, v]) => `<div class="kpi-box"><span>${escapeHtml(k)}</span><b>${escapeHtml(v)}</b></div>`).join("")}</div>`
      : "";

    const galleryHtml = state.detailImages.length
      ? `
        <div class="section-block">
          <div class="section-label"><span>原帖配图（共 ${state.detailImages.length} 张，点击放大）</span></div>
          <div class="gallery-grid">
            ${state.detailImages.map((img, idx) => `
              <div class="gallery-item" data-lightbox-idx="${idx}">
                <img src="${escapeHtml(safeUrl(img.src))}" alt="配图 ${idx + 1}" onerror="this.style.opacity='0.3'" />
                <span class="gallery-tag">${img.is_local ? "本地图" : "外链图"} #${idx + 1}</span>
              </div>
            `).join("")}
          </div>
        </div>
      `
      : "";

    const extBlock = d.has_external_article && d.external_body
      ? `
        <div class="external-article-card">
          <div class="external-header">${escapeHtml(d.external_header || "【外链关联全文】")}（${d.external_body.length} 字）</div>
          <div class="external-body">${escapeHtml(d.external_body)}</div>
        </div>
      `
      : "";

    const tags = [
      ...(d.mentioned_coins || []).map((c) => `<span class="hash-tag coin-tag">$${escapeHtml(c)}</span>`),
      ...(d.hashtags || []).map((t) => `<span class="hash-tag">#${escapeHtml(t)}</span>`),
    ];

    const videoBanner = d.has_video && d.video_url
      ? `<div class="section-block"><div class="section-label"><span>视频载体（仅保留链接/封面，未落盘 MP4）</span></div><div class="post-text-body">视频地址: <a href="${escapeHtml(safeUrl(d.video_url) || "#")}" target="_blank" rel="noopener noreferrer">${escapeHtml(d.video_url)}</a>${d.video_duration ? ` · 时长 ${d.video_duration}s` : ""}</div></div>`
      : "";

    const replyQuoteBanner = pextra.reply_to_text
      ? `<div class="section-block"><div class="section-label"><span>原消息引用前情 (reply_to_text)</span></div><div class="post-text-body">${escapeHtml(pextra.reply_to_text)}</div></div>`
      : "";

    const commentsHtml = (d.comments && d.comments.length)
      ? `
        <div class="section-block">
          <div class="section-label"><span>高赞 / 精选评论 (${d.comments.length} 条)</span></div>
          <div class="comment-list">
            ${d.comments.map((c) => {
              const cImgs = (c.images || []).map((im) => safeUrl(im.src)).filter(Boolean);
              const metaBits = [`👍 ${c.likes || 0}`];
              if (c.replies) metaBits.push(`💬 ${c.replies}`);
              if (c.views) metaBits.push(`👁 ${formatNumber(c.views)}`);
              metaBits.push(formatExactTime(c.publish_time));
              return `
                <div class="comment-item">
                  <div class="comment-head">
                    <span class="comment-author">${escapeHtml(c.author_name)}</span>
                    <span>${escapeHtml(metaBits.join(" · "))}</span>
                  </div>
                  <div class="comment-text">${escapeHtml(c.text || "(仅图片/无文本评论)")}</div>
                  ${cImgs.length ? `<div class="comment-imgs">${cImgs.map((u) => `<img src="${escapeHtml(u)}" alt="评论图" />`).join("")}</div>` : ""}
                </div>
              `;
            }).join("")}
          </div>
        </div>
      `
      : "";

    const hist = Array.isArray(d.engagement_history) && d.engagement_history.length > 1
      ? `
        <div class="section-block">
          <div class="section-label"><span>多轮复抓快照轨迹 (${d.engagement_history.length} 轮)</span></div>
          <table class="history-table">
            <thead><tr><th>抓取时间</th><th>阅读量</th><th>点赞</th><th>评论</th><th>热度分</th></tr></thead>
            <tbody>
              ${d.engagement_history.slice(-10).map((h) => `
                <tr>
                  <td>${escapeHtml(h.time_str || "-")}</td>
                  <td>${formatNumber(h.view_count)}</td>
                  <td>${formatNumber(h.like_count)}</td>
                  <td>${formatNumber(h.comment_count)}</td>
                  <td>${h.viral_score || 0}</td>
                </tr>
              `).join("")}
            </tbody>
          </table>
        </div>
      `
      : "";

    els.detailPane.innerHTML = `
      <div class="detail-wrap">
        <div class="detail-toolbar">
          <div class="detail-meta-pills">
            <span class="source-badge" style="background:${escapeHtml(d.source_color)}">${escapeHtml(d.source_label)}</span>
            <span class="mini-badge">${escapeHtml(d.sub_source_name)}</span>
            <span class="mini-badge">${escapeHtml(d.category)}</span>
            ${d.lang ? `<span class="mini-badge">${escapeHtml(d.lang)}</span>` : ""}
            <span class="mini-badge">ID: ${escapeHtml(d.post_id)}</span>
          </div>
          <div class="detail-actions">
            <button type="button" class="btn btn-sm" id="btn-copy-text">复制正文</button>
            ${originUrl ? `<a class="btn btn-sm btn-primary" href="${escapeHtml(originUrl)}" target="_blank" rel="noopener noreferrer">打开原文 ↗</a>` : ""}
          </div>
        </div>

        <h1 class="detail-title">${escapeHtml(d.title || (d.main_text || "").slice(0, 90) || "(无标题)")}</h1>
        <div class="detail-byline">
          <span>作者 / 频道：<b>${escapeHtml(author.author_name || d.sub_source_name)}</b></span>
          <span>发布时间：<b>${escapeHtml(formatExactTime(d.publish_time))}</b></span>
          ${d.first_seen_at ? `<span>首次入库：${escapeHtml(d.first_seen_at)}</span>` : ""}
          ${d.db_update_time ? `<span>最近更新：${escapeHtml(d.db_update_time)}</span>` : ""}
        </div>

        ${kpiHtml}
        ${videoBanner}
        ${galleryHtml}

        <div class="section-block">
          <div class="section-label"><span>主帖正文</span><span>${String(d.main_text || "").length} 字</span></div>
          <div class="post-text-body">${escapeHtml(d.main_text || "(仅图片/视频或空正文)")}</div>
        </div>

        ${replyQuoteBanner}
        ${extBlock}

        ${tags.length ? `<div class="tag-cloud">${tags.join("")}</div>` : ""}
        ${commentsHtml}
        ${hist}

        <details class="raw-json">
          <summary>查看 MongoDB 完整原始入库记录 JSON（无任何字段隐藏）</summary>
          <pre>${escapeHtml(JSON.stringify(d.raw_doc || d.metadata || {}, null, 2))}</pre>
        </details>
      </div>
    `;

    const copyBtn = document.getElementById("btn-copy-text");
    if (copyBtn) {
      copyBtn.addEventListener("click", async () => {
        try {
          await navigator.clipboard.writeText(d.raw_text || "");
          copyBtn.textContent = "已复制 ✓";
          setTimeout(() => { copyBtn.textContent = "复制正文"; }, 1600);
        } catch (_) {
          copyBtn.textContent = "复制受限";
        }
      });
    }

    document.querySelectorAll(".gallery-item[data-lightbox-idx]").forEach((el) => {
      el.addEventListener("click", () => openLightbox(Number(el.dataset.lightboxIdx || 0)));
    });
  }

  function renderOverviewTable(data) {
    const s = data.summary || {};
    const sources = data.sources || [];
    const nowTs = data.server_time_ts;

    els.overviewCards.innerHTML = `
      <div class="ov-kpi-card"><span>活跃数据源数</span><strong>${s.active_sources || 0} 个</strong></div>
      <div class="ov-kpi-card"><span>总入库条数</span><strong>${formatNumber(s.total_docs)}</strong></div>
      <div class="ov-kpi-card"><span>近 24 小时新增发布</span><strong>${formatNumber(s.recent_24h)}</strong></div>
      <div class="ov-kpi-card"><span>含本地/外链图片帖</span><strong>${formatNumber(s.with_image)}</strong></div>
      <div class="ov-kpi-card"><span>外链全文富化篇数</span><strong>${formatNumber(s.enriched)}</strong></div>
    `;

    els.overviewTbody.innerHTML = sources.map((src) => `
      <tr>
        <td>
          <span class="source-badge" style="background:${escapeHtml(src.color)}">${escapeHtml(src.short)}</span>
          <b style="margin-left:6px">${escapeHtml(src.label)}</b>
        </td>
        <td>${escapeHtml(src.group_label)}</td>
        <td>${src.sub_source_count} 个</td>
        <td><b>${formatNumber(src.total)}</b></td>
        <td>${formatNumber(src.recent_24h)}</td>
        <td>${escapeHtml(formatRelativeTime(src.latest_publish_time, nowTs))} <small style="color:#64748b">(${escapeHtml(formatExactTime(src.latest_publish_time).slice(5))})</small></td>
        <td>${src.with_image} <small style="color:#64748b">(${src.image_rate}%)</small></td>
        <td>${src.enriched} <small style="color:#059669">(${src.enriched_rate}%)</small></td>
        <td>${src.with_comments}</td>
        <td>${src.avg_text_len} 字</td>
        <td>
          <button type="button" class="btn btn-sm btn-secondary ov-browse-btn" data-source="${escapeHtml(src.source)}">浏览数据</button>
        </td>
      </tr>
    `).join("");

    document.querySelectorAll(".ov-browse-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.source = btn.dataset.source || "";
        state.subSource = "";
        state.hours = "0";
        els.filterHours.value = "0";
        switchView("feed");
        if (state.overview) renderSourceTree(state.overview.sources || []);
        loadPosts(1);
      });
    });
  }

  function openLightbox(idx) {
    if (!state.detailImages.length) return;
    state.lightboxIndex = (idx + state.detailImages.length) % state.detailImages.length;
    const item = state.detailImages[state.lightboxIndex];
    els.lightboxImg.src = safeUrl(item.src);
    els.lightboxCaption.textContent = `${state.lightboxIndex + 1} / ${state.detailImages.length} · ${item.is_local ? "本地缓存原图" : "远程图片"}`;
    els.lightbox.classList.remove("hidden");
  }

  function closeLightbox() {
    els.lightbox.classList.add("hidden");
  }

  async function openConfigModal() {
    els.configModal.classList.remove("hidden");
    els.configSections.innerHTML = '<div class="loading-state">正在加载配置文件...</div>';
    try {
      const [cfg, status] = await Promise.all([
        apiGet("/api/sources-config"),
        apiGet("/api/harvest/status"),
      ]);
      renderConfigModal(cfg);
      renderHarvestStatus(status);
      if (status.running) startStatusPolling();
    } catch (err) {
      els.configSections.innerHTML = `<div class="loading-state">读取配置失败: ${escapeHtml(err.message)}</div>`;
    }
  }

  function formatDurationShort(sec) {
    const s = Number(sec || 0);
    if (s >= 3600 && s % 3600 === 0) return `每 ${s / 3600} 小时 (${s}s)`;
    if (s >= 60 && s % 60 === 0) return `每 ${s / 60} 分钟 (${s}s)`;
    return `每 ${s} 秒`;
  }

  function renderConfigModal(cfg) {
    const news = cfg.news_sources || {};
    const allSources = cfg.all_sources || [];

    if (allSources.length) {
      els.singleSourceTriggers.innerHTML = allSources.map((item) => `
        <button type="button" class="btn btn-sm" data-trigger-source="${escapeHtml(item.source)}">拉取 ${escapeHtml(item.label)}</button>
      `).join("");
    } else {
      els.singleSourceTriggers.innerHTML = Object.keys(news).map((src) => `
        <button type="button" class="btn btn-sm" data-trigger-source="${escapeHtml(src)}">单独拉取 ${escapeHtml((news[src].meta || {}).label || src)}</button>
      `).join("");
    }

    const scheduleSection = allSources.length
      ? `
        <div class="config-block">
          <div class="config-block-head">
            <span>全量 ${allSources.length} 个统一适配器 —— 分源调度频率与限流风控档案</span>
            <span>命令行常驻：python platforms/harvester_runner.py --daemon --group all</span>
          </div>
          <div style="overflow-x:auto">
            <table class="history-table">
              <thead>
                <tr>
                  <th>数据源</th>
                  <th>分组</th>
                  <th>状态</th>
                  <th>建议调度频率</th>
                  <th>最低防封底线</th>
                  <th>限流风险</th>
                  <th>认证模式与注意事项</th>
                </tr>
              </thead>
              <tbody>
                ${allSources.map((s) => `
                  <tr>
                    <td><b>${escapeHtml(s.label)}</b> <small style="color:#64748b">(${escapeHtml(s.source)})</small></td>
                    <td>${escapeHtml(s.group)}</td>
                    <td>${s.enabled ? "✅ 启用" : "⏸ 关闭"}</td>
                    <td><b>${escapeHtml(formatDurationShort(s.interval_seconds))}</b></td>
                    <td>${escapeHtml(formatDurationShort(s.min_interval))}</td>
                    <td>${escapeHtml(s.rate_limit_risk)}</td>
                    <td style="white-space:normal;min-width:260px"><b>${escapeHtml(s.auth_mode)}</b>：${escapeHtml(s.note)}</td>
                  </tr>
                `).join("")}
              </tbody>
            </table>
          </div>
        </div>
      `
      : "";

    const newsBlocks = Object.entries(news).map(([src, info]) => {
      const entries = info.entries || [];
      const meta = info.meta || {};
      const listHtml = entries.length
        ? `<div class="config-entries">${entries.map((e) => {
            const on = e.enabled !== false;
            const title = e.name || e.handle || e.id || src;
            const cat = e.category ? ` · ${e.category}` : "";
            return `<div class="cfg-entry ${on ? "" : "off"}"><b>${on ? "✅" : "⏸"} ${escapeHtml(title)}</b><br/><span style="color:#64748b">${escapeHtml((e.id || e.handle || "") + cat)}</span></div>`;
          }).join("")}</div>`
        : '<div style="padding:10px 14px;font-size:12px;color:#64748b">接口全量模式，无需子列表配置。</div>';
      return `
        <div class="config-block">
          <div class="config-block-head">
            <span>${escapeHtml(meta.label || src)} (${escapeHtml(src)})</span>
            <span>${info.enabled ? "已开启" : "已关闭"} ${entries.length ? `· 启用 ${info.enabled_entries}/${info.total_entries}` : ""}</span>
          </div>
          ${listHtml}
        </div>
      `;
    }).join("");

    els.configSections.innerHTML = scheduleSection + newsBlocks;
  }

  function renderHarvestStatus(st) {
    if (!st) return;
    if (st.running) {
      els.harvestStatusBox.innerHTML = `⏳ 正在执行后台采集 <b>${escapeHtml(st.target)}</b>（开始于 ${escapeHtml(st.started_at)}），完成后将自动刷新列表...`;
    } else if (st.last_error) {
      els.harvestStatusBox.innerHTML = `❌ 上次采集失败 (${escapeHtml(st.finished_at || "-")})：${escapeHtml(st.last_error)}`;
    } else if (st.last_report) {
      const r = st.last_report;
      els.harvestStatusBox.innerHTML = `✅ 上次采集完成 (${escapeHtml(st.finished_at || "-")})：入库 <b>${r.total_harvested}</b> 条（新增 +${r.total_new_inserted} / 复抓 ~${r.total_repolled_updated}），外链正文 ${r.total_external_articles || 0} 篇，耗时 ${r.elapsed_seconds}s。`;
    } else {
      els.harvestStatusBox.textContent = "当前无运行中的采集任务，可点击上方按钮立即拉取最新突发情报。";
    }
  }

  async function triggerHarvest(body) {
    try {
      const resp = await fetch("/api/harvest", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      const data = await resp.json();
      renderHarvestStatus(data.status || { running: false, last_error: data.message });
      if (resp.ok) startStatusPolling();
    } catch (err) {
      els.harvestStatusBox.textContent = `触发失败: ${err.message}`;
    }
  }

  function startStatusPolling() {
    if (state.pollTimer) clearInterval(state.pollTimer);
    state.pollTimer = setInterval(async () => {
      try {
        const st = await apiGet("/api/harvest/status");
        renderHarvestStatus(st);
        if (!st.running) {
          clearInterval(state.pollTimer);
          state.pollTimer = null;
          loadOverview(0, false);
          loadPosts(1);
        }
      } catch (_) {
        clearInterval(state.pollTimer);
        state.pollTimer = null;
      }
    }, 2000);
  }

  function bindEvents() {
    els.modeTabs.forEach((btn) => {
      btn.addEventListener("click", () => switchView(btn.dataset.view));
    });

    els.groupPills.forEach((btn) => {
      btn.addEventListener("click", () => {
        state.group = btn.dataset.group || "";
        state.source = "";
        state.subSource = "";
        syncGroupPills();
        if (state.view !== "feed") switchView("feed");
        if (state.overview) renderSourceTree(state.overview.sources || []);
        loadPosts(1);
      });
    });

    let searchTimer = null;
    els.searchInput.addEventListener("input", () => {
      clearTimeout(searchTimer);
      searchTimer = setTimeout(() => {
        state.q = els.searchInput.value.trim();
        loadPosts(1);
      }, 280);
    });
    els.searchInput.addEventListener("keydown", (e) => {
      if (e.key === "Enter") {
        clearTimeout(searchTimer);
        state.q = els.searchInput.value.trim();
        loadPosts(1);
      }
    });

    els.btnRefresh.addEventListener("click", () => {
      loadOverview(0, state.view === "overview");
      if (state.view === "feed") loadPosts(state.page);
    });

    els.btnClearSource.addEventListener("click", () => {
      state.source = "";
      state.subSource = "";
      if (state.overview) renderSourceTree(state.overview.sources || []);
      loadPosts(1);
    });

    els.sourceTree.addEventListener("click", (e) => {
      const toggleBtn = e.target.closest("[data-toggle]");
      if (toggleBtn) {
        e.stopPropagation();
        const src = toggleBtn.dataset.toggle;
        if (state.expandedSources.has(src)) state.expandedSources.delete(src);
        else state.expandedSources.add(src);
        if (state.overview) renderSourceTree(state.overview.sources || []);
        return;
      }

      const subRow = e.target.closest(".sub-row");
      if (subRow) {
        state.group = "";
        state.source = subRow.dataset.source || "";
        state.subSource = subRow.dataset.sub || "";
        syncGroupPills();
        if (state.overview) renderSourceTree(state.overview.sources || []);
        loadPosts(1);
        return;
      }

      const srcRow = e.target.closest(".source-row");
      if (srcRow) {
        state.group = "";
        state.source = srcRow.dataset.source || "";
        state.subSource = "";
        state.expandedSources.add(state.source);
        syncGroupPills();
        if (state.overview) renderSourceTree(state.overview.sources || []);
        loadPosts(1);
      }
    });

    els.filterHours.addEventListener("change", () => {
      state.hours = els.filterHours.value;
      loadPosts(1);
    });
    els.filterCategory.addEventListener("change", () => {
      state.category = els.filterCategory.value;
      loadPosts(1);
    });
    els.filterSort.addEventListener("change", () => {
      state.sort = els.filterSort.value;
      loadPosts(1);
    });
    els.filterHasImage.addEventListener("change", () => {
      state.hasImage = els.filterHasImage.checked;
      loadPosts(1);
    });
    els.filterEnriched.addEventListener("change", () => {
      state.enrichedOnly = els.filterEnriched.checked;
      loadPosts(1);
    });
    els.filterExcludeVideo.addEventListener("change", () => {
      state.excludeVideo = els.filterExcludeVideo.checked;
      loadPosts(1);
    });

    els.btnResetFilters.addEventListener("click", () => {
      state.group = "";
      state.source = "";
      state.subSource = "";
      state.category = "";
      state.q = "";
      state.hours = "0";
      state.hasImage = false;
      state.enrichedOnly = false;
      state.excludeVideo = false;
      state.sort = "publish_time";
      els.searchInput.value = "";
      els.filterHours.value = "0";
      els.filterCategory.value = "";
      els.filterSort.value = "publish_time";
      els.filterHasImage.checked = false;
      els.filterEnriched.checked = false;
      els.filterExcludeVideo.checked = false;
      syncGroupPills();
      if (state.overview) renderSourceTree(state.overview.sources || []);
      loadPosts(1);
    });

    els.btnPrevPage.addEventListener("click", () => {
      if (state.page > 1) loadPosts(state.page - 1);
    });
    els.btnNextPage.addEventListener("click", () => {
      loadPosts(state.page + 1);
    });

    els.feedList.addEventListener("click", (e) => {
      const card = e.target.closest(".feed-card");
      if (!card) return;
      selectPost(card.dataset.source, card.dataset.postId);
    });

    els.overviewHours.addEventListener("change", () => {
      state.overviewHours = els.overviewHours.value;
      loadOverview(Number(state.overviewHours || 0), true);
    });

    els.btnOpenConfig.addEventListener("click", openConfigModal);
    els.btnCloseConfig.addEventListener("click", () => els.configModal.classList.add("hidden"));
    els.configModal.addEventListener("click", (e) => {
      if (e.target === els.configModal) els.configModal.classList.add("hidden");
      const grpBtn = e.target.closest("[data-trigger-group]");
      if (grpBtn) triggerHarvest({ group: grpBtn.dataset.triggerGroup });
      const srcBtn = e.target.closest("[data-trigger-source]");
      if (srcBtn) triggerHarvest({ sources: [srcBtn.dataset.triggerSource] });
    });

    els.lightboxClose.addEventListener("click", closeLightbox);
    els.lightboxPrev.addEventListener("click", () => openLightbox(state.lightboxIndex - 1));
    els.lightboxNext.addEventListener("click", () => openLightbox(state.lightboxIndex + 1));
    els.lightbox.addEventListener("click", (e) => {
      if (e.target === els.lightbox) closeLightbox();
    });

    document.addEventListener("keydown", (e) => {
      if (e.key === "Escape") {
        closeLightbox();
        els.configModal.classList.add("hidden");
        return;
      }
      if (document.activeElement && ["INPUT", "SELECT", "TEXTAREA"].includes(document.activeElement.tagName)) {
        return;
      }
      if (state.view === "feed" && state.items.length && (e.key === "ArrowDown" || e.key === "ArrowUp")) {
        e.preventDefault();
        const curIdx = state.items.findIndex((x) => `${x.source}:${x.post_id}` === state.selectedKey);
        const nextIdx = e.key === "ArrowDown"
          ? Math.min(state.items.length - 1, curIdx + 1)
          : Math.max(0, curIdx <= 0 ? 0 : curIdx - 1);
        const target = state.items[nextIdx];
        if (target) selectPost(target.source, target.post_id);
      }
    });
  }

  function init() {
    bindEvents();
    loadOverview(0, false);
    loadPosts(1);
  }

  init();
})();
