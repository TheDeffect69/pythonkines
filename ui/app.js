"use strict";

const el = id => document.getElementById(id);
const state = {token:"", role:"", kinescopeOnly:false, tab:"jobs", jobs:[], workers:[], job:null, worker:null,
  items:[], events:[], audit:[], offset:0, generation:0, busy:false, again:false};
const limit = 50;
const monitor = new LabMonitor();
const gallery = {offset:0, pageSize:12, total:0, query:"", source:"", revision:0, selected:null};
const newServers = new Map();
let serverSubmission=null;
el("endpoint").textContent = location.host;
const statusText = {
  created:"Создано", validating:"Проверка параметров", running:"В работе", pausing:"Переход на паузу",
  paused:"На паузе", stopping:"Останавливается", stopped:"Остановлено", completed:"Завершено",
  failed:"Ошибка", deleting:"Удаление", pending:"В ожидании", checking:"Проверяется", not_found:"Отсутствует",
  found:"Найдено", download_queued:"В очереди", downloading:"Скачивается", skipped:"Пропущено",
  forbidden:"Доступ закрыт", rate_limited:"Ограничение частоты", retry_wait:"Ожидает повтора",
  cancelled:"Отменено", online:"На связи", offline:"Не на связи", disabled:"Отключён"
};
const itemStatuses = ["pending","checking","not_found","found","download_queued","downloading","completed","skipped","forbidden","rate_limited","retry_wait","failed","cancelled"];
const num = v => v == null || v === "" || !Number.isFinite(Number(v)) ? "—" : Number(v).toLocaleString("ru-RU",{maximumFractionDigits:2});
const plural = new Intl.PluralRules("ru");
function noun(count, one, few, many) {
  return ({one, few})[plural.select(count)] || many;
}
const size = v => {
  if (v == null || !Number.isFinite(+v)) return "—";
  let n = +v, unit = 0;
  while (n >= 1024 && unit < 4) { n /= 1024; unit++; }
  return num(n) + " " + ["Б","КиБ","МиБ","ГиБ","ТиБ"][unit];
};
function time(v) {
  if (v == null || v === "") return "—";
  const date = new Date(typeof v === "number" ? (v < 1e12 ? v * 1000 : v) : v);
  return isNaN(date) ? "—" : date.toLocaleString("ru-RU");
}
function duration(v) {
  if (v == null || !Number.isFinite(+v)) return "Не определено";
  const s = Math.max(0, Math.round(v));
  return [Math.floor(s/3600),Math.floor(s%3600/60),s%60].map(n=>String(n).padStart(2,"0")).join(":");
}
function node(tag, text, cls) {
  const result = document.createElement(tag);
  if (text != null) result.textContent = text;
  if (cls) result.className = cls;
  return result;
}
function button(text, fn, cls) {
  const result = node("button", text, cls);
  result.type = "button"; result.addEventListener("click", fn);
  return result;
}
function pill(status) {
  let cls = "";
  if (["online","running","completed","found"].includes(status)) cls = "good";
  if (["failed","forbidden","offline"].includes(status)) cls = "bad";
  if (["paused","pausing","rate_limited","retry_wait"].includes(status)) cls = "warn";
  return node("span", statusText[status] || status || "—", "pill "+cls);
}
function table(id, headers, rows, emptyText) {
  const host = el(id);
  if (!rows.length && id !== "jobs-list") {
    host.replaceChildren(node("p", state.token ? emptyText : "Для просмотра данных войдите в систему.", "empty"));
    return;
  }
  const t = node("table"), tr = t.createTHead().insertRow();
  headers.forEach(label => { const th = node("th", label); th.scope="col"; tr.append(th); });
  const body = t.createTBody();
  if (!rows.length) {
    const cell = body.insertRow().insertCell();
    cell.colSpan = headers.length;
    cell.className = "empty-cell";
    const empty = node("div", null, "queue-empty");
    const icon = node("span", null, "empty-spool");
    icon.setAttribute("aria-hidden", "true");
    const copy = node("div");
    copy.append(node("strong", state.token ? "Заданий пока нет" : "Очередь доступна после входа"));
    copy.append(node("p", state.token && operate() ? "Создайте задание и задайте диапазон ID." :
      state.token ? "Здесь появятся задания оператора." : "Для подключения потребуется токен доступа."));
    empty.append(icon, copy);
    cell.append(empty);
  }
  for (const {cells, selected, onSelect} of rows) {
    const row = body.insertRow();
    if (selected) row.className = "selected";
    if (onSelect) {
      row.classList.add("selectable");
      row.onclick=event=>{if (!event.target.closest("button")) onSelect();};
    }
    cells.forEach((value, index) => {
      const cell = row.insertCell();
      cell.dataset.label = headers[index];
      cell.append(value instanceof Node ? value : document.createTextNode(value ?? "—"));
    });
  }
  host.replaceChildren(t);
}
function facts(id, entries) {
  el(id).replaceChildren(...entries.map(([key,value]) => {
    const group=node("div"); group.append(node("dt",key),node("dd",value??"—")); return group;
  }));
}
function notice(message) { el("notice").textContent=message; el("notice").hidden=!message; }
async function request(path, method="GET", data, token=state.token, csv=false, credentials="omit") {
  const response = await fetch("/api"+path, {method,cache:"no-store",credentials,redirect:"error",
    headers:{Authorization:"Bearer "+token,...(data === undefined ? {} : {"Content-Type":"application/json"})},
    body:data === undefined ? undefined : JSON.stringify(data)});
  if (!response.ok) {
    const body=await response.json().catch(()=>({}));
    throw new Error(body.error?.message || body.message || (typeof body.error==="string" && body.error) || "Ошибка HTTP "+response.status);
  }
  return csv ? response.blob() : (response.status===204 ? {} : await response.json());
}
const jobPath = id => "/jobs/"+encodeURIComponent(id);
const workerPath = id => "/workers/"+encodeURIComponent(id);
const blockLabel = c => c ? "#"+c.id+" · "+c.range_start+"…"+c.range_end : "—";
const operate = () => ["operator","administrator"].includes(state.role);
const admin = () => state.role === "administrator";
const query = () => {
  const params = new URLSearchParams();
  if (el("filter-id").value.trim()) params.set("external_id",el("filter-id").value.trim());
  if (el("filter-status").value) params.set("status",el("filter-status").value);
  return params;
};
function selectTab(tab) {
  state.tab=tab; state.generation++;
  if (tab==="gallery") loadGallery();
  for (const n of document.querySelectorAll("[data-tab]")) {
    const active=n.dataset.tab===tab;
    n.toggleAttribute("aria-current",active);
    if (active) n.setAttribute("aria-current","page");
    el(n.dataset.tab+"-view").hidden=!active;
  }
  refresh();
}
function renderOverview() {
  const {jobs,workers}=state;
  el("new-job").disabled=!operate(); el("new-job").hidden=!operate(); el("audit-tab").hidden=!admin();
  el("add-server").hidden=!admin();
  el("provider-settings").hidden=!admin();
  renderServerFeedback();
  el("connect-panel").hidden=Boolean(state.token);
  el("updated").hidden=!state.token;
  el("refresh").disabled=!state.token;
  el("job-count").hidden=!state.token;
  el("job-count").textContent=num(jobs.length);
  el("all-workers").disabled=!state.token;
  renderNodeList(workers);
  const running = jobs.filter(j=>j.status==="running").length;
  el("running").textContent=state.token ? num(running) : "—";
  el("running").nextElementSibling.textContent=noun(running, "задание", "задания", "заданий");
  el("online").textContent=state.token ? num(workers.filter(w=>w.online).length) : "—";
  el("node-total").textContent=state.token ? "из "+num(workers.length)+" "+noun(workers.length, "сервера", "серверов", "серверов") : "серверов";
  for (const [id,key] of [["processed","processed"],["files","downloaded"]]) {
    const total = jobs.reduce((v,j)=>v+(Number(j[key])||0),0);
    el(id).textContent=state.token ? num(total) : "—";
    if (id==="files") el(id).nextElementSibling.textContent=noun(total, "файл", "файла", "файлов");
  }
  table("jobs-list",["Задание","Состояние","Диапазон ID","Обработано","Скорость, ID/с","Ошибки"],
    jobs.map(j=>({selected:j.id===state.job,onSelect:()=>chooseJob(j),cells:[
      button(j.name||"Задание "+j.id,()=>chooseJob(j),"link"),
      pill(j.status),j.source_mode==="kinescope_project"?"Весь проект":num(j.range_start)+" … "+(j.range_end==null?"∞":num(j.range_end)),num(j.processed),num(j.speed),num(j.errors)]})),
    "Заданий пока нет.");
  table("workers-list",["Узел","Подключение","Потоки","Блок","Активные загрузки","Последняя связь"],
    workers.map(w=>({selected:w.id===state.worker,onSelect:()=>chooseWorker(w),cells:[
      button(w.name||w.id,()=>chooseWorker(w),"link"),
      pill(!w.enabled?"disabled":w.online?"online":"offline"),num(w.thread_override??w.threads),blockLabel(w.current_chunk),num(w.metrics?.active_downloads),time(w.last_heartbeat)]})),
    "Нет зарегистрированных узлов.");
  const alerts=monitor.evaluate(jobs,workers,Date.now()/1000);
  el("warnings").hidden=!alerts.length;
  el("warning-count").textContent="Предупреждения · "+alerts.length;
  el("warning-list").replaceChildren(...alerts.map(a=>node("li",a.message)));
}
function chooseJob(job) {
  state.job=job.id;state.offset=0;state.generation++;
  state.items=[];state.events=[];
  renderOverview();renderJob(job);renderItems();renderEvents("events-list",[],el("filter-event").value);
  el("job-detail").scrollIntoView({block:"start"});
  refresh();
}
function chooseWorker(worker) {
  state.worker=worker.id;
  state.generation++;
  renderOverview();
  renderWorker(worker);
  el("worker-detail").scrollIntoView({block:"nearest"});
}
function renderNodeList(workers) {
  const host = el("node-list");
  if (!workers.length) {
    host.replaceChildren(node("p", state.token ? "Ожидаем регистрации первого агента." : "Войдите, чтобы увидеть подключённые серверы.", "empty"));
    return;
  }
  const rows = workers.slice(0, 4).map(worker => {
    const row = node("div", null, "node-row");
    row.dataset.status = !worker.enabled ? "disabled" : worker.online ? "online" : "offline";
    const name = button(worker.name || worker.id, () => {
      state.worker = worker.id;
      selectTab("workers");
    }, "link");
    const threads = num(worker.thread_override ?? worker.threads);
    row.append(name, node("small", statusText[row.dataset.status] + " · " + threads + " пот."));
    return row;
  });
  host.replaceChildren(...rows);
}
function renderServerFeedback() {
  const box=el("server-feedback");
  box.hidden=!admin() || !newServers.size;
  const rows=[];
  for (const record of newServers.values()) {
    const worker=state.workers.find(w=>w.id===record.id);
    let message;
    if (worker?.online) message="на связи · heartbeat "+time(worker.last_heartbeat);
    else if (record.status==="failed") message=record.detail||record.error||"установка завершилась ошибкой";
    else if (["queued","installing","waiting"].includes(record.status)) message=record.detail||"выполняется Ansible-установка";
    else if (worker) message="нет связи · последний heartbeat "+time(worker.last_heartbeat);
    else message=record.checkError||"ожидание регистрации и первого heartbeat";
    rows.push(node("span",(record.name||record.id)+" · "+record.id+" — "+message));
  }
  box.replaceChildren(...rows);
}
async function checkNewServers() {
  if (!admin() || state.tab!=="workers") return;
  if (state.kinescopeOnly) {renderServerFeedback();return;}
  const waiting=[...newServers.values()].filter(record=>record.status==="starting" &&
    !state.workers.some(w=>w.id===record.id) && !record.pending);
  await Promise.all(waiting.map(async record=>{
    record.pending=true;
    try {
      const reply=await request("/servers","POST",record.payload);
      record.status=reply.status;record.error=reply.error;record.checkError=null;
    } catch(err) { record.checkError="не удалось проверить запуск: "+err.message; }
    finally { record.pending=false; }
  }));
  renderServerFeedback();
}
function serverRequestId() {
  if (crypto.randomUUID) return crypto.randomUUID();
  const b=crypto.getRandomValues(new Uint8Array(16));
  b[6]=b[6]&15|64; b[8]=b[8]&63|128;
  const hex=Array.from(b,v=>v.toString(16).padStart(2,"0")).join("");
  return [hex.slice(0,8),hex.slice(8,12),hex.slice(12,16),hex.slice(16,20),hex.slice(20)].join("-");
}
function updateServerAuth() {
  const form=el("server-form"), key=form.elements.auth_type.value==="key";
  el("server-password-field").hidden=key;
  el("server-key-field").hidden=!key;
  form.elements.password.disabled=key;
  form.elements.password.required=state.kinescopeOnly&&!key;
  form.elements.private_key.disabled=!key;
  form.elements.private_key.required=state.kinescopeOnly&&key;
}
el("server-form").elements.auth_type.onchange=updateServerAuth;
formAction("server-form",async form=>{
  const threads=Number(form.get("threads")), token=state.token;
  if (state.kinescopeOnly) {
    const payload={request_id:serverRequestId(),name:form.get("server_name").trim(),host:form.get("host").trim(),
      port:Number(form.get("port")),user:form.get("user").trim(),auth_type:form.get("auth_type"),threads,
      password:form.get("password")||"",private_key:form.get("private_key")||"",sudo_password:form.get("sudo_password")||""};
    const reply=await request("/servers","POST",payload);
    if (state.token!==token) return;
    newServers.set(reply.id,reply);state.worker=reply.id;renderServerFeedback();
    return;
  }
  if (!serverSubmission || serverSubmission.threads!==threads) serverSubmission={threads,request_id:serverRequestId()};
  const payload=serverSubmission;
  const reply=await request("/servers","POST",payload);
  if (state.token!==token) return;
  newServers.set(reply.id,{...reply,payload});
  serverSubmission=null; state.worker=reply.id;renderServerFeedback();
});
el("add-server").onclick=()=>{
  const form=el("server-form"), remote=el("remote-server-fields");
  form.reset();form.elements.threads.value=4;
  remote.hidden=!state.kinescopeOnly;
  el("remote-server-help").hidden=!state.kinescopeOnly;
  for (const field of remote.elements||remote.querySelectorAll("input,select,textarea")) field.disabled=!state.kinescopeOnly;
  if (state.kinescopeOnly) {
    form.elements.auth_type.disabled=false;
    el("server-title").textContent="Установить агент на Linux-сервер";
    el("server-submit").textContent="Установить через Ansible";
  } else {
    el("server-title").textContent="Добавить рабочий сервер";
    el("server-submit").textContent="Создать сервер";
  }
  updateServerAuth();openDialog("server-dialog");
};
el("provider-settings").onclick=async()=>{
  const status=el("provider-status");
  status.textContent="Загружаем настройки…";
  openDialog("provider-dialog");
  try {
    const config=await request("/settings/kinescope");
    status.textContent=config.configured?"Токен задан. Чтобы заменить его, введите новый.":"Введите токен рабочего пространства Kinescope.";
  } catch(err) { status.textContent=err.message; }
};
el("provider-dialog").addEventListener("close",()=>el("provider-form").reset());
formAction("provider-form",async form=>{
  await request("/settings/kinescope","POST",{token:form.get("provider_token").trim()});
});

function renderGallery(items) {
  const list=el("gallery-list");
  list.replaceChildren(...items.map(item=>{
    const card=node("article",null,"gallery-item"), title=item.title||"Видео "+item.id;
    card.append(node("h3",title),node("p",[size(item.size),item.worker_id].filter(Boolean).join(" · "),"hint"));
    const actions=node("div",null,"actions");
    if (item.available) {
      actions.append(button("Смотреть",()=>openVideo(item),"primary"),
        button("Скачать",()=>downloadVideo(item)));
    } else actions.append(pill("Файл недоступен"));
    card.append(actions);return card;
  }));
  el("gallery-status").textContent=gallery.total ? "Найдено видео: "+num(gallery.total) :
    (gallery.query?"По вашему запросу видео не найдены.":"Загруженных видео пока нет.");
  const first=gallery.offset+1, last=gallery.offset+items.length;
  el("gallery-page").textContent=first+"–"+last+" из "+num(gallery.total);
  el("gallery-pager").hidden=!items.length;
  el("gallery-prev").disabled=gallery.offset===0;
  el("gallery-next").disabled=last>=gallery.total;
}
async function loadGallery() {
  const revision=++gallery.revision;
  el("gallery-refresh").disabled=!state.token;
  el("gallery-search").disabled=!state.token;
  el("gallery-source").disabled=!state.token;
  el("gallery-list").replaceChildren();el("gallery-pager").hidden=true;
  el("gallery-status").textContent=state.token?"Загрузка видео…":"Для просмотра видео войдите в систему.";
  if (!state.token) return;
  const params=new URLSearchParams({q:gallery.query,limit:gallery.pageSize,offset:gallery.offset});
  if (gallery.source) {
    const [type,id]=gallery.source.split(":");
    params.set(type,id);
  }
  try {
    const result=await request("/gallery?"+params);
    if (revision!==gallery.revision || state.tab!=="gallery") return;
    const select=el("gallery-source"), projects=node("optgroup"), jobs=node("optgroup");
    projects.label="Проекты Kinescope"; jobs.label="Задания";
    const seen=new Set();
    for (const job of result.jobs||[]) {
      if (job.project_id && !seen.has(job.project_id)) {
        projects.append(new Option(job.project_id,"project_id:"+job.project_id));seen.add(job.project_id);
      }
      jobs.append(new Option("#"+job.id+" · "+job.name,"job_id:"+job.id));
    }
    select.replaceChildren(new Option("Все видео",""));
    if (projects.childElementCount) select.append(projects);
    if (jobs.childElementCount) select.append(jobs);
    select.value=gallery.source;
    if (gallery.source && select.selectedIndex<0) {gallery.source="";gallery.offset=0;return loadGallery();}
    gallery.total=result.total;
    if (!result.items.length && gallery.offset>0) {
      gallery.offset=Math.max(0,Math.floor((gallery.total-1)/gallery.pageSize)*gallery.pageSize);
      if (gallery.offset<Number(params.get("offset"))) return loadGallery();
    }
    renderGallery(result.items);
  } catch(err) {
    if (revision===gallery.revision) el("gallery-status").textContent="Не удалось загрузить галерею. "+err.message;
  }
}
async function videoURL(item) {
  const reply=await request("/gallery/"+encodeURIComponent(item.id)+"/play","POST",{},state.token,false,"same-origin");
  if (typeof reply.url!=="string" || !reply.url) throw new Error("Пустая ссылка на файл.");
  const url=new URL(reply.url,location.origin);
  if (url.origin!==location.origin || !["http:","https:"].includes(url.protocol) || url.username || url.password)
    throw new Error("Координатор вернул недопустимую ссылку на файл.");
  return url;
}
async function downloadVideo(item) {
  const token=state.token;
  try {
    const url=await videoURL(item);
    if (token!==state.token) return;
    url.searchParams.set("download","1");
    const anchor=node("a");anchor.href=url.href;anchor.download="";anchor.click();
  } catch(err) {
    if (token===state.token) (el("video-dialog").open?el("player-feedback"):el("gallery-status")).textContent=
      "Не удалось открыть файл для скачивания. "+err.message;
  }
}
async function openVideo(item) {
  const dialog=el("video-dialog"), player=el("gallery-player");
  const selected={item};gallery.selected=selected;
  el("video-title").textContent=item.title||"Видео "+item.id;
  el("player-feedback").textContent="Подготовка видео…";
  if (!dialog.open) dialog.showModal();
  try {
    const url=await videoURL(item);
    if (gallery.selected!==selected || !dialog.open) return;
    player.src=url.href;el("player-feedback").textContent="";
    player.play().catch(()=>{ /* Native controls allow explicit playback. */ });
  } catch(err) {
    if (gallery.selected===selected) el("player-feedback").textContent="Не удалось открыть видео. "+err.message;
  }
}
el("gallery-player").onerror=()=>{
  if (gallery.selected) el("player-feedback").textContent="Браузер не смог воспроизвести файл. Откройте видео повторно или скачайте его.";
};
el("video-dialog").onclose=()=>{
  gallery.selected=null;
  const player=el("gallery-player");player.pause();player.removeAttribute("src");player.load();
};
el("video-download").onclick=()=>{if (gallery.selected) downloadVideo(gallery.selected.item);};
let galleryDelay;
el("gallery-search").oninput=()=>{
  clearTimeout(galleryDelay);gallery.revision++;gallery.query=el("gallery-search").value.trim();gallery.offset=0;
  galleryDelay=setTimeout(loadGallery,240);
};
el("gallery-prev").onclick=()=>{gallery.offset=Math.max(0,gallery.offset-gallery.pageSize);loadGallery();};
el("gallery-next").onclick=()=>{gallery.offset+=gallery.pageSize;loadGallery();};
el("gallery-refresh").onclick=loadGallery;
el("gallery-source").onchange=event=>{gallery.source=event.target.value;gallery.offset=0;loadGallery();};
function renderJob(j) {
  el("job-detail").hidden=!j;
  if (!j) return;
  el("job-title").textContent=j.name||"Задание "+j.id;
  el("job-state").textContent=(statusText[j.status]||j.status)+" · "+j.id;
  const reason=j.catalog_error || j.stop_reason;
  const reasons={missing_kinescope_token:"На координаторе не настроен токен Kinescope.",ambiguous_numeric_link:"Несколько видео проекта имеют один числовой ID.",invalid_catalog:"Некорректный ответ каталога проекта."};
  el("job-failure").hidden=j.status!=="failed";
  if (reason==="http_400") reasons.http_400="Kinescope отклонил запрос каталога (HTTP 400). Для нового задания выберите проект через «Получить список проектов».";
  el("job-failure").textContent=j.status==="failed" ? (reasons[reason]||reason||"Подробности приведены в событиях задания.") : "";
  const count="total_items" in j ? j.total_items : (j.range_end==null?null:j.range_end-j.range_start+1);
  const progress = el("job-progress");
  if (count === 0 && j.status==="completed") progress.value=100;
  else if (count > 0 && j.retry_pending == null) progress.value = Math.min(100, 100 * j.processed / count);
  else progress.removeAttribute("value");
  if (j.retry_pending != null) el("job-percent").textContent = "Повтор · " + num(j.retry_pending) + " ID";
  else el("job-percent").textContent = count===0 && j.status==="completed"?"Проект пуст":count > 0 ? num(progress.value) + " %" : num(j.processed) + " ID";
  const active=state.workers.filter(w=>w.online && w.current_chunk?.job_id===j.id);
  const sum=k=>active.reduce((total,w)=>total+(Number(w.metrics?.[k])||0),0);
  facts("job-facts",[
    ["Источник",({kinescope_project:"Проект Kinescope",kinescope_range:"Диапазон Kinescope"})[j.source_mode]||"Диапазон стенда"],
    ...(j.project_id?[["ID проекта",j.project_id]]:[]),
    ["Прогресс",count==null?num(j.processed)+" ID":num(j.processed)+" / "+num(count)+(count>0?" ("+num(100*j.processed/count)+" %)":"")],
    ["Найдено",num(j.found)],["Загружено файлов",num(j.downloaded)],["Ошибки",num(j.errors)],
    ["Скачано данных",size(j.bytes_downloaded)],["Средняя обработка",num(j.speed)+" ID/с"],
    ["Текущая обработка",num(sum("processed_per_second"))+" ID/с"],["Средняя загрузка",size(j.download_speed)+"/с"],
    ["Текущая загрузка",size(sum("download_bytes_per_second"))+"/с"],["Активные серверы",num(active.length)],
    ["Занятые потоки",num(sum("active_checks")+sum("active_downloads"))],["Активные загрузки",num(sum("active_downloads"))],
    ["Оставшееся время",count==null?"Не определено":duration(j.eta_seconds)],
    ["Потоков на узел",num(j.threads)],["Общий лимит, запросов/с",num(j.rate_limit)],
    ["Лимит проверок, запросов/с",j.check_rps==null?"Общий бюджет":num(j.check_rps)],
    ["Лимит загрузок, запросов/с",j.download_rps==null?"Общий бюджет":num(j.download_rps)],
    ["Размер блока",num(j.chunk_size)],["Блоков в очереди",num(j.queue_size)],
    ["Старейший блок в очереди",j.queue_size?duration(j.oldest_queued_seconds):"Очередь пуста"],
    ["Последний прогресс",time(j.last_progress_at)],["Создано",time(j.created_at)]
  ]);
  const actions=el("job-actions"); actions.replaceChildren();
  if (!operate()) return;
  for (const [action,label,states] of [
    ["start","Запустить",["created"]],["pause","Мягкая пауза",["running"]],["resume","Продолжить",["paused"]],
    ["stop","Остановить",["created","validating","running","paused","pausing"]],["retry","Повторить ошибки",["stopped","paused","completed","failed"]]
  ]) {
    if (!states.includes(j.status) || (action==="retry" && !j.errors)) continue;
    actions.append(button(label,()=>{
      const exec=()=>request(jobPath(j.id)+"/"+action,"POST",{});
      if (action==="stop") confirmAction(label,"Активные операции будут остановлены с сохранением прогресса.",exec);
      else run(exec);
    },action==="stop"?"danger":""));
  }
  actions.append(button("Настройки",()=>settings("Параметры задания",jobPath(j.id),[
    ["threads","Потоков на узел",j.threads,1],["rate_limit","Общий лимит, запросов/с",j.rate_limit,1],
    ["check_rps","Проверки, запросов/с",j.check_rps,1,true],["download_rps","Загрузки, запросов/с",j.download_rps,1,true]
  ],j.worker_ids||[],j)));
}
function renderItems() {
  const states=el("items-mode").value==="states";
  const headers=states?["ID","Статус","Сервер","Блок","Попытка","Время"]:["ID","Статус","Материал","Сервер","Размер","Диагностика"];
  table("items-list",headers,state.items.map(i=>({cells:[
    button(i.source_video_id?i.source_video_id+" · № "+i.external_id:String(i.external_id),()=>showHistory(state.job,i.external_id),"link"),pill(i.status),...(states?
      [i.worker_id,i.chunk_id,i.attempt,time(i.ts)]:[i.metadata?.title,i.worker_id,size(i.file?.size??i.file?.size_bytes??i.metadata?.size),i.error||"—"])]})),
    "Записей с такими параметрами пока нет.");
  el("export").hidden=states;
  el("page").textContent="Страница "+(1+Math.floor(state.offset/limit));
  el("prev").disabled=state.offset===0; el("next").disabled=state.items.length<limit;
}
let historyRequest=0;
async function showHistory(job,id,offset=0) {
  const dialog=el("history-dialog"), ticket=++historyRequest;
  if (!dialog.open) dialog.showModal();
  el("history-title").textContent="История ID "+id;
  el("history-list").textContent="Загрузка…";
  el("history-prev").disabled=true;el("history-next").disabled=true;
  try {
    const rows=await request(jobPath(job)+"/items/"+encodeURIComponent(id)+"/history?limit="+limit+"&offset="+offset);
    if (!dialog.open || ticket!==historyRequest) return;
    table("history-list",["Время","Статус","Узел","Попытка"],rows.map(i=>({cells:[time(i.ts),pill(i.status),i.worker_id,i.attempt]})),"История пока пуста.");
    el("history-prev").disabled=offset===0;el("history-next").disabled=rows.length<limit;
    el("history-prev").onclick=()=>showHistory(job,id,offset-limit);
    el("history-next").onclick=()=>showHistory(job,id,offset+limit);
  } catch(err) { if (ticket===historyRequest) el("history-list").textContent=err.message; }
}
function renderEvents(id,source,term) {
  const rows=source.filter(e=>Object.values(e).join(" ").toLowerCase().includes(term.toLowerCase()));
  table(id,["Время","Компонент / пользователь","Операция","Результат","Узел / ID","Сообщение"],
    rows.map(e=>({cells:[time(e.ts),e.component||e.actor||e.role,e.operation||e.action,e.result||e.status,
      [e.worker_id,e.external_id].filter(v=>v!=null).join(" · ")||"—",e.message||e.detail||"—"]})),
    "Нет подходящих записей.");
}
const metricLabels = {
  active_checks:"Активные проверки",active_downloads:"Активные загрузки",free_space_gb:"Свободно, ГБ",
  total_space_gb:"Объём диска, ГБ",uptime_seconds:"Время работы, с",processed_per_second:"Скорость проверки, ID/с",
  download_bytes_per_second:"Скорость загрузки, Б/с",bytes_downloaded:"Загружено, Б",processed:"Обработано ID",
  found:"Найдено",errors:"Ошибки",retries:"Повторы",http_requests:"HTTP-запросы",http_statuses:"HTTP-статусы",
  cpu_percent:"Загрузка CPU, %",load_average:"Системная нагрузка",ram_total_bytes:"RAM всего, Б",ram_used_bytes:"RAM занято, Б",
  swap_used_bytes:"Swap занято, Б",disk_read_bytes:"Прочитано с диска, Б",disk_write_bytes:"Записано на диск, Б",
  network_rx_bytes:"Входящий трафик, Б",network_tx_bytes:"Исходящий трафик, Б",open_files:"Открытые файлы",
  active_connections:"Активные соединения",active_items:"Активные материалы",avg_check_seconds:"Средняя проверка, с",avg_download_seconds:"Средняя загрузка, с"
};
function renderWorker(w) {
  el("worker-detail").hidden=!w;
  renderService(w);
  if (!w) return;
  el("worker-title").textContent=w.name||w.id;
  facts("worker-facts",[["ID",w.id],["Адрес",w.host||w.address],["Версия агента",w.version],
    ["Последняя связь",time(w.last_heartbeat)],["Текущий блок",blockLabel(w.current_chunk)],["Потоки",num(w.thread_override??w.threads)]]);
  const metrics=w.metrics||{};
  const display=Object.entries(metrics).map(([key,value])=>{
    let valueText=value;
    if (key==="active_items" && Array.isArray(value)) {
      valueText=value.map(i=>[i.external_id,i.title,statusText[i.status]||i.status,size(i.bytes)+" / "+size(i.size)].filter(Boolean).join(" · ")).join("\n")||"—";
    } else if (typeof value==="number") valueText=num(value);
    else if (typeof value==="object") valueText=JSON.stringify(value);
    return [metricLabels[key]||key,valueText];
  });
  facts("worker-metrics",display.length?display:[["Состояние","Ожидание первого отчёта агента"]]);
  const host=el("worker-actions");host.replaceChildren();
  if (!operate()) return;
  host.append(button("Настройки узла",()=>settings("Параметры узла",workerPath(w.id),[
    ["threads","Потоки",w.thread_override,1,true],["worker_rps","Общий лимит узла, запросов/с",w.worker_rps,1,true],
    ["check_rps","Проверки, запросов/с",w.check_rps,1,true],["download_rps","Загрузки, запросов/с",w.download_rps,1,true]
  ])));
  host.append(button(w.enabled?"Отключить":"Включить",()=>{
    const exec=()=>request(workerPath(w.id),"PATCH",{enabled:!w.enabled});
    if (w.enabled) confirmAction("Отключить узел","Координатор прекратит выдавать узлу новые блоки.",exec);
    else run(exec);
  }));
}
const serviceInfo=new Map();
const serviceActions=[
  ["status","Проверить службу",""],
  ["start","Запустить службу","Координатор отправит команду запуска службы агента."],
  ["restart","Перезапустить службу","Координатор перезапустит службу агента. Текущие операции могут прерваться."],
  ["update","Обновить агент","Координатор запустит установленную на узле службу обновления агента."]
];
function renderService(w) {
  const panel=el("service-panel"), actions=el("service-actions"), feedback=el("service-result");
  panel.hidden=!w||!admin(); actions.replaceChildren(); feedback.textContent="";
  if (panel.hidden) return;
  const configured=w.ssh_configured===true;
  const info=serviceInfo.get(w.id);
  feedback.textContent=configured ? info?.message||"" : "Узел отсутствует в SSH-инвентаре координатора.";
  for (const [action,label,explanation] of serviceActions) {
    const invoke=async()=>{
      if (serviceInfo.get(w.id)?.pending) return;
      const token=state.token;
      serviceInfo.set(w.id,{pending:true,message:label+"…"});
      if (state.worker===w.id) renderService(w);
      try {
        const response=await request(workerPath(w.id)+"/service","POST",{action});
        const message=action==="status" ? (response.status||"Служба активна.") : "Выполнено: "+label+".";
        if (state.token===token) serviceInfo.set(w.id,{message});
      } catch (err) {
        if (state.token===token) serviceInfo.set(w.id,{message:"Операция не выполнена. "+err.message});
        throw err;
      } finally {
        if (state.worker===w.id && state.token===token) renderService(w);
      }
    };
    const control=button(label,()=>{
      if (action==="status") run(invoke);
      else confirmAction(label+" · "+(w.name||w.id),explanation,invoke);
    });
    control.disabled=!configured||Boolean(info?.pending);
    actions.append(control);
  }
}
async function refresh() {
  if (!state.token) return;
  if (state.busy) { state.again=true; return; }
  state.busy=true;
  const generation=state.generation;
  try {
    const requests=[request("/jobs"),request("/workers")];
    if (admin()&&state.kinescopeOnly) requests.push(request("/servers"));
    const [jobs,workers,deployments=[]]=await Promise.all(requests);
    if (generation!==state.generation) return;
    state.jobs=jobs;state.workers=workers;
    if (state.kinescopeOnly) {
      const active=new Set(deployments.map(record=>record.id));
      for (const id of newServers.keys()) if (!active.has(id)) newServers.delete(id);
      for (const record of deployments) newServers.set(record.id,record);
    }
    if (!jobs.some(j=>j.id===state.job)) {state.job=jobs[0]?.id??null;state.offset=0;}
    if (!workers.some(w=>w.id===state.worker)) state.worker=workers[0]?.id??null;
    renderOverview();
    if (state.tab==="jobs") {
      const j=jobs.find(j=>j.id===state.job);
      renderJob(j);
      if (j) {
        const params=query(); params.set("limit",limit); params.set("offset",state.offset);
        const [items,events]=await Promise.all([request(jobPath(j.id)+"/"+el("items-mode").value+"?"+params),request(jobPath(j.id)+"/events")]);
        if (generation!==state.generation) return;
        state.items=items;state.events=events;renderItems();renderEvents("events-list",events,el("filter-event").value);
      }
    } else if (state.tab==="workers") {
      renderWorker(workers.find(w=>w.id===state.worker));
      await checkNewServers();
    }
    else if (state.tab==="audit" && admin()) {
      const audit=await request("/audit");
      if (generation!==state.generation) return;
      state.audit=audit; renderEvents("audit-list",audit,el("audit-search").value);
    }
    el("updated").textContent="Обновлено "+new Date().toLocaleTimeString("ru-RU");
    el("connection").textContent=({viewer:"Наблюдатель",operator:"Оператор",administrator:"Администратор"})[state.role]||"На связи";
    el("connection").dataset.state="online";
  } catch (err) {
    if (generation===state.generation) {notice(err.message);el("connection").textContent="Ошибка обновления";el("connection").dataset.state="error";}
  } finally {
    state.busy=false;
    if (state.again) {state.again=false;queueMicrotask(refresh);}
  }
}
function logout() {
  state.generation++;
  gallery.revision++;gallery.query="";gallery.offset=0;gallery.selected=null;el("gallery-search").value="";
  gallery.source="";el("gallery-source").replaceChildren(new Option("Все видео",""));
  el("gallery-list").replaceChildren();el("gallery-status").textContent="";el("gallery-pager").hidden=true;
  if (el("video-dialog").open) el("video-dialog").close();
  newServers.clear();serverSubmission=null;
  serviceInfo.clear();
  Object.assign(state,{token:"",role:"",kinescopeOnly:false,jobs:[],workers:[],items:[],events:[],audit:[],job:null,worker:null,offset:0});
  el("connection").textContent="Гостевой режим";el("connection").dataset.state="guest";el("session-button").textContent="Войти";
  el("updated").textContent="Данные координатора";
  el("auth-form").reset();el("job-form").reset();el("filter-id").value="";el("filter-status").value="";
  el("events-list").replaceChildren();el("items-list").replaceChildren();el("audit-list").replaceChildren();
  el("job-facts").replaceChildren();el("worker-facts").replaceChildren();el("worker-metrics").replaceChildren();
  renderOverview();renderJob(null);renderWorker(null);notice("");selectTab("jobs");
}
function openDialog(id) {
  const dlg=el(id);dlg.querySelector(".form-error").textContent="";dlg.showModal();
}
function formAction(formId, fn) {
  const form=el(formId);
  form.onsubmit=async event=>{
    event.preventDefault();
    const submit=form.querySelector("button:not([type=button])");submit.disabled=true;
    try { await fn(new FormData(form)); form.closest("dialog").close();notice("");await refresh(); }
    catch(err) { form.querySelector(".form-error").textContent=err.message; }
    finally { submit.disabled=false; }
  };
}
async function run(fn) { try { await fn();notice("");await refresh(); } catch(err) { notice(err.message); } }
function settings(title,path,specs,workerIds,job) {
  el("settings-title").textContent=title;
  const remove=el("delete-job");
  remove.hidden=!job || !admin();
  remove.onclick=()=> {
    if (!job || !admin()) return;
    if (!["created","paused","stopped","completed","failed","deleting"].includes(job.status)) {
      el("settings-form").querySelector(".form-error").textContent="Остановите задание перед удалением файлов.";
      return;
    }
    el("settings-dialog").close();
    confirmAction("Удалить задание №"+job.id+"?", "«"+job.name+"». Будут удалены результаты задания и скачанные для него файлы ("+num(job.downloaded)+"). Восстановить их из диспетчера нельзя.",async()=>{
      await request(path,"DELETE");
      state.generation++; state.offset=0;
      if (state.job===job.id) state.job=null;
    });
  };
  el("settings-fields").replaceChildren(...specs.map(([name,title,value,min,optional])=>{
    const label=node("label",title),input=node("input");
    Object.assign(input,{name,type:"number",min,value:value??(optional?"":min),required:!optional,
      placeholder:optional?"По умолчанию":""});label.append(input);return label;
  }));
  if (workerIds) {
    const label=node("label","Рабочие серверы (без выбора — все)"),select=node("select");
    select.multiple=true;select.name="worker_ids"; label.append(select);
    state.workers.forEach(w=>select.add(new Option(w.name||w.id,w.id,false,workerIds.includes(w.id))));
    el("settings-fields").append(label);
  }
  formAction("settings-form",form=>{
    const data=Object.fromEntries(specs.map(([key])=>[key,form.get(key)===""?null:Number(form.get(key))]));
    if (workerIds) data.worker_ids=form.getAll("worker_ids");
    return request(path,"PATCH",data);
  });
  openDialog("settings-dialog");
}
function confirmAction(title, text, fn) {
  el("confirm-title").textContent=title;el("confirm-text").textContent=text;
  formAction("confirm-form",fn);openDialog("confirm-dialog");
}
formAction("auth-form",async form=>{
  const token=form.get("token").trim();
  const me=await request("/me","GET",undefined,token);
  state.generation++;state.token=token;state.role=me.role;state.kinescopeOnly=me.kinescope_only===true;
  applySourceCapabilities();
  if (state.tab==="gallery") loadGallery();
  el("auth-form").reset();el("session-button").textContent="Выйти";
});
formAction("job-form",async form=>{
  const data=Object.fromEntries(form);
  if (data.source_mode!=="range") {
    data.project_id=data.project_id.trim();
    if (!data.project_id) throw new Error("Введите ID проекта Kinescope.");
  }
  if (data.source_mode==="kinescope_range") {
    const value=data.range.trim(), bounded=/^\[\s*(\d+)\s*,\s*(\d+)\s*\]$/.exec(value);
    if (!/^\d+$/.test(value) && (!bounded || BigInt(bounded[1])>BigInt(bounded[2]))) {
      throw new Error("Укажите конечный диапазон [A,B] с A ≤ B или верхнюю границу B.");
    }
  }
  if (!data.name.trim()) delete data.name;
  for (const key of ["max_items","max_seconds","stop_on_consecutive_missing","check_rps","download_rps"]) data[key]=data[key]===""?null:Number(data[key]);
  for (const key of ["threads","rate_limit","chunk_size","max_retries","request_timeout_seconds","min_free_space_gb"]) data[key]=Number(data[key]);
  data.worker_ids=form.getAll("worker_ids");if (!data.worker_ids.length) delete data.worker_ids;
  const created=await request("/jobs","POST",data);
  state.job=created.id;state.offset=0;selectTab("jobs");
});
el("session-button").onclick=()=>state.token?logout():openDialog("auth-dialog");
el("connect-panel").onclick=()=>openDialog("auth-dialog");
el("all-workers").onclick=()=>selectTab("workers");
function applySourceCapabilities() {
  const select=el("job-form").elements.source_mode;
  const fixture=select.querySelector('option[value="range"]');
  fixture.hidden=state.kinescopeOnly;
  fixture.disabled=state.kinescopeOnly;
  if (state.kinescopeOnly && select.value==="range") select.value="kinescope_project";
  updateSourceForm();
}
function updateSourceForm() {
  const fields=el("job-form").elements, mode=fields.source_mode.value;
  el("project-field").hidden=mode==="range";
  fields.project_id.disabled=mode==="range"; fields.project_id.required=mode!=="range";
  el("range-field").hidden=mode==="kinescope_project";
  fields.range.disabled=mode==="kinescope_project"; fields.range.required=mode==="kinescope_range";
  el("range-field").querySelector(".hint").textContent=mode==="kinescope_range"?
    "Числовые ID проекта. Укажите обе границы [A,B] или верхнюю границу B для диапазона от нуля.":
    "[A,B] — обе границы включительно. A — от 0 до A. [A,] — от A без верхней границы. Пустое поле — от 0 без верхней границы.";
}
el("job-form").elements.source_mode.onchange=updateSourceForm;
const projectChoice=el("project-choice"), projectInput=el("job-form").elements.project_id;
projectChoice.onchange=()=>{projectInput.value=projectChoice.value;};
projectInput.oninput=()=>{projectChoice.value=projectInput.value;};
el("load-projects").onclick=async()=>{
  const button=el("load-projects"), message=el("project-message"), generation=state.generation;
  button.disabled=true;
  message.textContent="Загружаем проекты…";
  el("project-choice-field").hidden=true;
  try {
    const projects=await request("/kinescope/projects");
    if (generation!==state.generation) return;
    projectChoice.replaceChildren(new Option("Выберите проект",""),
      ...projects.map(project=>new Option(project.name+" · "+project.id,project.id)));
    el("project-choice-field").hidden=!projects.length;
    message.textContent=projects.length?"":"Для этой рабочей зоны список проектов пуст.";
    if (projects.length===1) {
      projectChoice.selectedIndex=1;
      projectInput.value=projectChoice.value;
    } else {
      projectInput.value="";
    }
  } catch (error) {
    if (generation===state.generation) message.textContent=error.message;
  } finally { button.disabled=false; }
};
el("new-job").onclick=()=>{
  el("project-choice-field").hidden=true;
  projectChoice.replaceChildren();
  el("project-message").textContent="";
  const select=el("job-form").elements.worker_ids;
  select.replaceChildren(...state.workers.map(w=>new Option(w.name||w.id,w.id)));
  applySourceCapabilities();
  openDialog("job-dialog");
};
for (const b of document.querySelectorAll("[data-close]")) b.onclick=()=>b.closest("dialog").close();
for (const b of document.querySelectorAll("[data-tab]")) b.onclick=()=>selectTab(b.dataset.tab);
for (const s of itemStatuses) el("filter-status").add(new Option(statusText[s],s));
el("refresh").onclick=()=>{notice("");refresh();};
function page(offset) {state.offset=offset;state.generation++;refresh();}
let delay;
el("filter-id").oninput=()=>{clearTimeout(delay);delay=setTimeout(()=>page(0),250);};
el("filter-status").onchange=()=>page(0);
el("items-mode").onchange=()=>page(0);
el("filter-event").oninput=()=>renderEvents("events-list",state.events,el("filter-event").value);
el("audit-search").oninput=()=>renderEvents("audit-list",state.audit,el("audit-search").value);
el("prev").onclick=()=>page(Math.max(0,state.offset-limit)); el("next").onclick=()=>page(state.offset+limit);
el("export").onclick=()=>run(async()=>{
  const params=query();params.set("format","csv");
  const blob=await request(jobPath(state.job)+"/items?"+params,"GET",undefined,state.token,true);
  const url=URL.createObjectURL(blob),a=node("a");
  a.href=url;a.download="job-"+state.job+"-results.csv";a.click();setTimeout(()=>URL.revokeObjectURL(url),30000);
});
logout();
setInterval(()=>refresh(),3000);
