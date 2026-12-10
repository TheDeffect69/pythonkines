"use strict";

const el = id => document.getElementById(id);
const state = {token:"", role:"", kinescopeOnly:false, tab:"jobs", jobs:[], workers:[], job:null, worker:null,
  items:[], events:[], audit:[], offset:0, generation:0, busy:false, again:false};
const limit = 50;
const monitor = new LabMonitor();
const gallery = {offset:0, pageSize:12, total:0, query:"", source:"", revision:0, selected:null};
const newServers = new Map();
let retryServerId=null;
el("endpoint").textContent = location.host;
const statusText = {
  created:"Создано", validating:"Проверка параметров", running:"В работе", pausing:"Переход на паузу",
  paused:"На паузе", stopping:"Останавливается", stopped:"Остановлено", completed:"Завершено",
  failed:"Ошибка", deleting:"Удаление", pending:"В ожидании", checking:"Проверяется", not_found:"Отсутствует",
  found:"Найдено", download_queued:"В очереди", downloading:"Скачивается", assembling:"Сборка файла",
  transferring:"Передача координатору", skipped:"Пропущено",
  forbidden:"Доступ закрыт", rate_limited:"Ограничение частоты", retry_wait:"Ожидает повтора",
  cancelled:"Отменено", online:"На связи", offline:"Не на связи", disabled:"Отключён"
};
const streamErrors = {
  download_link_unavailable:"Доступна повторная проверка потока", stream_tools_unavailable:"На сервере нет браузера или FFmpeg",
  stream_access_denied:"Плеер ограничил доступ", stream_not_found:"Поток записи не найден",
  stream_encrypted:"Поток защищён", stream_dash_unsupported:"Эта запись использует DASH",
  stream_live_unsupported:"Нужна завершённая запись", stream_player_timeout:"Плеер не ответил",
  invalid_stream_playlist:"Плейлист повреждён или не поддерживается", invalid_stream_origin:"Адрес потока не поддерживается",
  stream_segment_incomplete:"Фрагмент загрузился не полностью", stream_too_large:"Поток превышает допустимый размер",
  stream_assembly_failed:"FFmpeg не смог собрать файл", stream_assembly_timeout:"Сборка заняла слишком много времени",
  stream_incomplete_output:"Длительность или дорожки файла не прошли проверку",
  stream_transfer_failed:"Не удалось передать файл координатору",
  http_401:"Kinescope требует входа", http_403:"Kinescope отказал в доступе", http_404:"Источник потока недоступен",
  http_429:"Достигнут лимит запросов Kinescope", source_connection:"Связь с источником прервалась"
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
const operate = () => ["operator","administrator"].includes(state.role);
const admin = () => state.role === "administrator";
const deployServers = () => admin() && state.kinescopeOnly;
const query = () => {
  const params = new URLSearchParams();
  if (el("filter-id").value.trim()) params.set("external_id",el("filter-id").value.trim());
  if (el("filter-status").value) params.set("status",el("filter-status").value);
  return params;
};
function selectTab(tab) {
  if (tab==="audit" && state.tab!==tab) resetAudit();
  state.tab=tab; state.generation++;
  showJobButtons();
  if (tab==="gallery") loadGallery();
  for (const n of document.querySelectorAll("[data-tab]")) {
    const active=n.dataset.tab===tab;
    n.toggleAttribute("aria-current",active);
    if (active) n.setAttribute("aria-current","page");
    el(n.dataset.tab+"-view").hidden=!active;
  }
  refresh();
}
function showJobButtons() {
  el("new-job").hidden=state.tab!=="jobs" || !operate();
}
function renderOverview() {
  showJobButtons();
  const {jobs,workers}=state;
  el("new-job").disabled=!operate(); el("audit-tab").hidden=!admin();
  el("add-server").hidden=!deployServers();
  el("preview-server-form").hidden=!admin() || state.kinescopeOnly;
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
  renderWorkerPicker(workers);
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
function renderWorkerPicker(workers) {
  const host=el("workers-list");
  const entries=workers.map(w=>[w.id,w.name||w.id,!w.enabled?"disabled":w.online?"online":"offline"]);
  const signature=JSON.stringify([Boolean(state.token),state.worker,entries]);
  if (host.dataset.signature===signature) return;
  const focused=host.contains(document.activeElement)?document.activeElement.dataset.workerId:null;
  host.dataset.signature=signature;
  if (!entries.length) {
    host.replaceChildren(node("p",state.token?"Нет зарегистрированных узлов.":"Войдите, чтобы увидеть серверы.","empty"));
    return;
  }
  const controls=entries.map(([id,name,status])=>{
    const control=button(null,()=>chooseWorker(id),"worker-choice");
    control.dataset.workerId=id;
    control.setAttribute("aria-pressed",String(id===state.worker));
    control.append(node("span",name,"worker-choice-name"),pill(status));
    return control;
  });
  host.replaceChildren(...controls);
  if (focused) controls.find(control=>control.dataset.workerId===focused)?.focus({preventScroll:true});
}
function chooseWorker(id) {
  const worker=state.workers.find(w=>w.id===id);
  if (!worker || state.worker===id) return;
  state.worker=id;
  state.generation++;
  renderOverview();
  renderWorker(worker);
  refresh();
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
  const rows=[];
  for (const record of deployServers()?newServers.values():[]) {
    const worker=state.workers.find(w=>w.id===record.id);
    if (worker && record.status==="online") continue;
    let message;
    if (record.status==="failed") message=record.detail||record.error||"установка завершилась ошибкой";
    else if (["queued","installing","waiting"].includes(record.status)) message=record.detail||"выполняется Ansible-установка";
    else if (worker) message="нет связи · последний heartbeat "+time(worker.last_heartbeat);
    else message="ожидание регистрации и первого heartbeat";
    const row=node("div",null,"actions");
    row.append(node("span",(record.name||record.id)+" — "+message));
    if (state.kinescopeOnly && record.status==="failed") {
      row.append(button("Повторить установку",()=>openServerSetup(record),"link"));
    }
    if (state.kinescopeOnly && ["online","failed"].includes(record.status)) {
      row.append(removeServerButton(record));
    }
    rows.push(row);
  }
  box.replaceChildren(...rows);
  box.hidden=!rows.length;
}
function removeServerButton(record) {
  return button("Убрать из пула",()=>confirmAction("Убрать сервер "+(record.name||record.id),
    "Текущие блоки вернутся в очередь. Принятые координатором видео и история сохранятся.",
    ()=>request("/servers/"+encodeURIComponent(record.id),"DELETE")),"danger");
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
  if (!deployServers()) return;
  const threads=Number(form.get("threads")), token=state.token;
  const payload={request_id:serverRequestId(),name:form.get("server_name").trim(),host:form.get("host").trim(),
    port:Number(form.get("port")),user:form.get("user").trim(),auth_type:form.get("auth_type"),threads,
    password:form.get("password")||"",private_key:form.get("private_key")||"",sudo_password:form.get("sudo_password")||""};
  const route=retryServerId?"/servers/"+encodeURIComponent(retryServerId)+"/retry":"/servers";
  const reply=await request(route,"POST",payload);
  if (state.token!==token) return;
  newServers.set(reply.id,reply);state.worker=reply.id;renderServerFeedback();
});
function openServerSetup(record=null){
  if (!admin() || (record && !deployServers())) return;
  const preview=!state.kinescopeOnly;
  const form=el("server-form"), remote=el("remote-server-fields");
  retryServerId=record?.id??null;
  form.reset();form.elements.threads.value=4;
  remote.hidden=false;
  const help=el("remote-server-help");
  help.hidden=false;
  help.textContent=preview?"Предпросмотр. Установка доступна через Docker-координатор."
    :"Пароль или ключ используются только во время Ansible-установки и не сохраняются.";
  el("server-title").textContent=record?"Повторить установку агента":"Установить агент на Ubuntu 24.04 LTS";
  el("server-submit").textContent="Установить через Ansible";
  el("server-submit").disabled=preview;
  form.elements.host.readOnly=form.elements.port.readOnly=Boolean(record);
  if (record) {
    form.elements.server_name.value=record.name;
    form.elements.host.value=record.host;
    form.elements.port.value=record.port;
    form.elements.user.value=record.ssh_user;
    form.elements.auth_type.value=record.auth_type;
    form.elements.threads.value=record.threads;
  }
  updateServerAuth();openDialog("server-dialog");
}
el("add-server").onclick=()=>openServerSetup();
el("preview-server-form").onclick=()=>openServerSetup();
el("server-dialog").addEventListener("close",()=>el("server-form").reset());
function renderGallery(items) {
  const list=el("gallery-list");
  previewObserver.disconnect();
  list.replaceChildren(...items.map(item=>{
    const card=node("article",null,"gallery-item"), title=item.title||"Видео "+item.id;
    const preview=node("div",null,"gallery-preview");
    preview.append(node("span","Кадр пока недоступен"));
    card.append(preview);
    card.append(node("h3",title),node("p",[item.external_id!=null?"ID "+item.external_id:"",
      item.height?item.height+"p":"",item.duration_ms?duration(item.duration_ms/1000):"",
      size(item.size),item.worker_id].filter(Boolean).join(" · "),"hint"));
    const actions=node("div",null,"actions");
    if (item.available) {
      preview.dataset.file=String(item.id);
      previewObserver.observe(preview);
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
let previewQueue=Promise.resolve();
const previewObserver=new IntersectionObserver(entries=>{
  for (const {target,isIntersecting} of entries){
    if (!isIntersecting) continue;
    previewObserver.unobserve(target);
    previewQueue=previewQueue.then(()=>state.tab==="gallery" && target.isConnected && loadVideoPreview(target));
  }
});
async function loadVideoPreview(target){
  const video=node("video");
  try {
    video.muted=true;
    video.preload="auto";
    const url=await videoURL({id:target.dataset.file});
    await new Promise((resolve,reject)=>{
      const timer=setTimeout(()=>reject(new Error("preview_timeout")),5000);
      video.onloadeddata=()=>{clearTimeout(timer);resolve();};
      video.onerror=()=>{clearTimeout(timer);reject(new Error("preview_unavailable"));};
      video.src=url;
      video.load();
    });
    if(!target.isConnected || !video.videoWidth || !video.videoHeight) return;
    const frame=node("canvas");
    frame.width=Math.min(360,video.videoWidth);
    frame.height=Math.max(1,Math.round(frame.width*video.videoHeight/video.videoWidth));
    frame.getContext("2d").drawImage(video,0,0,frame.width,frame.height);
    target.replaceChildren(frame);
  } catch {
    // Placeholder stays visible if this browser cannot decode a frame.
  } finally {
    video.removeAttribute("src");video.load();
  }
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
  const streaming=j.source_mode==="kinescope_download";
  const stream=streaming?active.find(w=>w.metrics?.active_items?.length):null;
  const current=stream?.metrics.active_items[0];
  const streamStage=current?(current.status==="checking"?"Определение потока":statusText[current.status]||current.status):
    j.waiting_for_stream_worker?"Ожидает сервер с поддержкой потокового скачивания":null;
  el("job-progress-label").textContent=streaming?"Скачивание видео":"Обработка диапазона";
  const stage=el("job-stream-stage"), stageText=streamStage||"";
  stage.hidden=!stageText;
  if (stage.textContent!==stageText) stage.textContent=stageText;
  if (current?.segments_total && current.status==="downloading") {
    progress.value=100*current.segments_done/current.segments_total;
    el("job-percent").textContent=num(progress.value)+" % фрагментов";
  }
  facts("job-facts",[
    ["Источник",({kinescope_project:"Проект Kinescope",kinescope_range:"Диапазон Kinescope",kinescope_scan:"Поиск по ID Kinescope",kinescope_download:"Скачивание из ленты"})[j.source_mode]||"Диапазон стенда"],
    ...(current?[["Рабочий сервер",stream.name||stream.id],["Получено от Kinescope",size(current.bytes)],
      ...(current.segments_total?[["Фрагменты",num(current.segments_done)+" / "+num(current.segments_total)]]:[])]:[]),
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
    ["start","Запустить",["created"]],["pause","Мягкая пауза",["running"]],
    ["resume","Продолжить",j.source_mode==="kinescope_scan" || (streaming && j.processed===0)
      ?["paused","stopped"]:["paused"]],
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
      [i.worker_id,i.chunk_id,i.attempt,time(i.ts)]:[i.metadata?.title,i.worker_id,size(i.file?.size??i.file?.size_bytes??i.metadata?.size),streamErrors[i.error]||i.error||"—"])]})),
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
const percent = value=>num(value)+" %";
const usage = (used,total)=>Number.isFinite(used) && total>0?Math.max(0,Math.min(100,100*used/total)):null;
const workerCharts = [
  {key:"cpu",label:"Загрузка CPU",color:"#91d6ba",read:m=>m.cpu_percent,format:percent,max:100},
  {key:"ram",label:"Память",color:"#b3b0f2",read:m=>usage(m.ram_used_bytes,m.ram_total_bytes),format:percent,max:100},
  {key:"disk",label:"Занято на диске",color:"#ffb376",
    read:m=>Number.isFinite(m.free_space_gb)?usage(m.total_space_gb-m.free_space_gb,m.total_space_gb):null,format:percent,max:100},
  {key:"checks",label:"Проверка ID",color:"#8ecae8",read:m=>m.processed_per_second,format:v=>num(v)+" ID/с"},
  {key:"speed",label:"Скорость скачивания",color:"#e9c78f",read:m=>m.download_bytes_per_second,format:v=>size(v)+"/с"},
  {key:"downloads",label:"Активные загрузки",color:"#a1cf93",read:m=>m.active_downloads,format:num,step:1}
];
const chartClock=new Intl.DateTimeFormat("ru-RU",{hour:"2-digit",minute:"2-digit"});
el("metric-window").onchange=()=>{state.generation++;refresh();};
function svgNode(tag,attrs) {
  const element=document.createElementNS("http://www.w3.org/2000/svg",tag);
  for (const [key,value] of Object.entries(attrs)) element.setAttribute(key,value);
  return element;
}
function drawWorkerChart(chart,samples,start,seconds,maxGap) {
  const card=node("article",null,"metric-card");
  card.style.setProperty("--metric-color",chart.color);
  const heading=node("header",null,"metric-card-heading");
  const points=samples.map(s=>({ts:s.ts,value:chart.read(s.metrics)}));
  const values=points.filter(p=>Number.isFinite(p.value) && p.value>=0);
  const latest=values.at(-1);
  const value=node("strong",latest?chart.format(latest.value):"—");
  if (latest) value.title="Измерено "+time(latest.ts);
  heading.append(node("h4",chart.label),value);
  card.append(heading);
  if (!latest) {
    card.append(node("p","Нет измерений за этот период","metric-empty"));
    return card;
  }

  const peak=Math.max(0,...values.map(p=>p.value));
  const scaleUnit=chart.key==="speed" && peak>=1024?1024**Math.min(4,Math.floor(Math.log2(peak)/10)):1;
  const factor=scaleUnit*10**Math.floor(Math.log10(peak/scaleUnit||1));
  const step=Math.max(chart.step||0,factor/2);
  const ceiling=chart.max||Math.max(2*step,Math.ceil(peak/(2*step))*2*step);
  const frame=node("div",null,"metric-frame");
  const scale=node("div",null,"metric-scale");
  scale.setAttribute("aria-hidden","true");
  scale.append(...[ceiling,ceiling/2,0].map(tick=>node("span",chart.format(tick))));

  const width=400,height=120,padding=3;
  const plot=svgNode("svg",{viewBox:`0 0 ${width} ${height}`,preserveAspectRatio:"none",role:"img",
    "aria-label":`${chart.label} за ${seconds/60} минут. Последнее измерение ${chart.format(latest.value)}`});
  const gradientId="metric-fill-"+chart.key;
  const defs=svgNode("defs",{});
  const gradient=svgNode("linearGradient",{id:gradientId,x1:"0",y1:"0",x2:"0",y2:"1",gradientUnits:"objectBoundingBox"});
  gradient.append(svgNode("stop",{offset:"0%","stop-color":chart.color,"stop-opacity":.3}),
    svgNode("stop",{offset:"100%","stop-color":chart.color,"stop-opacity":.025}));
  defs.append(gradient);
  plot.append(defs);

  const segments=[];
  let segment=null,previous=null;
  for (const {ts,value} of points) {
    if (!Number.isFinite(value) || value<0) { previous=null; continue; }
    if (previous===null || ts-previous>maxGap) {
      segment=[];
      segments.push(segment);
    }
    const x=padding+(width-2*padding)*(ts-start)/seconds;
    const y=height-padding-(height-2*padding)*Math.min(1,value/ceiling);
    segment.push([x,y]);
    previous=ts;
  }
  const fill=[],lines=[];
  for (const part of segments) {
    const path="M"+part.map(([x,y])=>`${x.toFixed(2)},${y.toFixed(2)}`).join("L");
    // A very short segment with rounded caps keeps a lone sample visible.
    lines.push(part.length===1?path+"h.01":path);
    if (part.length>1) fill.push(`${path}V${height}H${part[0][0].toFixed(2)}Z`);
  }
  plot.append(svgNode("path",{class:"metric-area",d:fill.join(" "),fill:`url(#${gradientId})`}),
    svgNode("path",{class:"metric-line",d:lines.join(" "),"vector-effect":"non-scaling-stroke"}));

  const timeline=node("div",null,"metric-timeline");
  timeline.setAttribute("aria-hidden","true");
  timeline.append(...[start,start+seconds/2,start+seconds].map(t=>node("span",chartClock.format(t*1000))));
  frame.append(scale,plot,timeline);
  card.append(frame);
  return card;
}
function drawWorkerCharts(samples,worker,seconds) {
  const end=Date.now()/1000, start=end-seconds;
  const data=samples.filter(s=>s.metrics && s.ts>=start && s.ts<=end).sort((a,b)=>a.ts-b.ts);
  const maxGap=2*(worker.heartbeat_interval_seconds||5);
  el("worker-charts").replaceChildren(...workerCharts.map(chart=>drawWorkerChart(chart,data,start,seconds,maxGap)));
}
function renderWorker(w) {
  const detail=el("worker-detail");
  detail.hidden=!w;
  if (detail.dataset.workerId!==(w?.id||"")) {
    detail.dataset.workerId=w?.id||"";
    el("worker-charts").replaceChildren();
  }
  renderService(w);
  if (!w) return;
  el("worker-title").textContent=w.name||w.id;
  const stream=el("worker-stream");
  stream.classList.toggle("good",Boolean(w.stream_download));
  stream.textContent=w.stream_download?"Потоковое скачивание доступно":"Потоковое скачивание недоступно";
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
  const managed=deployServers()?newServers.get(w.id):null;
  if (managed?.status==="online") host.append(removeServerButton(managed));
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
  panel.hidden=!admin()||w?.ssh_configured!==true; actions.replaceChildren(); feedback.textContent="";
  if (panel.hidden) return;
  const info=serviceInfo.get(w.id);
  feedback.textContent=info?.message||"";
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
    control.disabled=Boolean(info?.pending);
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
    if (deployServers()) requests.push(request("/servers"));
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
    } else if (state.tab==="feed") {
      await refreshFeed(generation);
    } else if (state.tab==="workers") {
      const worker=workers.find(w=>w.id===state.worker);
      renderWorker(worker);
      if(worker){
        const seconds=Number(el("metric-window").value);
        const samples=await request(workerPath(worker.id)+"/metrics?seconds="+seconds+"&limit=5000");
        if(generation!==state.generation) return;
        drawWorkerCharts(samples,worker,seconds);
      }
    }
    else if (state.tab==="audit" && admin()) {
      const size=Number(el("audit-size").value);
      const params=new URLSearchParams({q:el("audit-search").value.trim(),offset:auditPage*size,limit:size+1});
      if (auditAnchor!==null) params.set("anchor",auditAnchor);
      const audit=await request("/audit?"+params);
      if (generation!==state.generation) return;
      if (auditAnchor===null) auditAnchor=audit[0]?.id??0;
      state.audit=audit.slice(0,size); renderEvents("audit-list",state.audit,"");
      el("audit-page").textContent="Страница "+(auditPage+1);
      el("audit-prev").disabled=auditPage===0;
      el("audit-next").disabled=audit.length<=size;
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
  resetFeed();
  gallery.revision++;gallery.query="";gallery.offset=0;gallery.selected=null;el("gallery-search").value="";
  gallery.source="";el("gallery-source").replaceChildren(new Option("Все видео",""));
  el("gallery-list").replaceChildren();el("gallery-status").textContent="";el("gallery-pager").hidden=true;
  if (el("video-dialog").open) el("video-dialog").close();
  newServers.clear();
  serviceInfo.clear();
  Object.assign(state,{token:"",role:"",kinescopeOnly:false,jobs:[],workers:[],items:[],events:[],audit:[],job:null,worker:null,offset:0});
  el("connection").textContent="Гостевой режим";el("connection").dataset.state="guest";el("session-button").textContent="Войти";
  el("updated").textContent="Данные координатора";
  el("auth-form").reset();el("job-form").reset();el("filter-id").value="";el("filter-status").value="";
  el("events-list").replaceChildren();el("items-list").replaceChildren();el("audit-list").replaceChildren();
  el("job-facts").replaceChildren();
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
    const effect=job.linked_downloads
      ?"Будут удалены результаты поиска, связанные задания на скачивание ("+num(job.linked_downloads)+") и их файлы."
      :"Будут удалены результаты задания и скачанные для него файлы ("+num(job.downloaded)+").";
    confirmAction("Удалить задание №"+job.id+"?", "«"+job.name+"». "+effect,async()=>{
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
  rangeSummary();
  if (state.tab==="gallery") loadGallery();
  el("auth-form").reset();el("session-button").textContent="Выйти";
});
formAction("job-form",async form=>{
  if (form.get("job_type")==="download") {
    const selectedWorker=form.get("download_worker");
    const payload={worker_ids:selectedWorker?[selectedWorker]:[]};
    if (form.get("download_scope")==="all") {
      payload.all=true;
    } else {
      if (!jobDownloadSelection.size) throw new Error("Добавьте хотя бы одно видео в список.");
      payload.items=[...jobDownloadSelection.values()].map(({item})=>item);
    }
    const result=await request("/feed/downloads","POST",payload);
    if (!result.job_ids.length) throw new Error("В ленте нет новых видео для скачивания.");
    state.job=result.job_ids[0];state.offset=0;selectTab("jobs");
    return;
  }
  const data=Object.fromEntries(form);
  delete data.job_type;
  data.source_mode="kinescope_scan";
  if (!rangeSummary()) throw new Error("Проверьте границы диапазона.");
  data.range="["+data.range_start+","+data.range_end+"]";
  delete data.range_start;
  delete data.range_end;
  if (!data.name.trim()) delete data.name;
  for (const key of ["max_items","max_seconds","stop_on_consecutive_missing","check_rps","download_rps"]) data[key]=data[key]===""?null:Number(data[key]);
  for (const key of ["threads","rate_limit","chunk_size","max_retries","request_timeout_seconds","min_free_space_gb"]) data[key]=Number(data[key]);
  data.worker_ids=form.getAll("worker_ids");if (!data.worker_ids.length) delete data.worker_ids;
  const created=await request("/jobs","POST",data);
  await request(jobPath(created.id)+"/start","POST",{});
  state.job=created.id;state.offset=0;selectTab("jobs");
});
el("session-button").onclick=()=>state.token?logout():openDialog("auth-dialog");
el("connect-panel").onclick=()=>openDialog("auth-dialog");
el("all-workers").onclick=()=>selectTab("workers");
function rangeSummary() {
  const {range_start:first,range_end:last}=el("job-form").elements;
  const valid=value=>/^[0-9]{1,19}$/.test(value) && BigInt(value)<=9223372036854775806n;
  const ordered=valid(first.value) && valid(last.value) && BigInt(first.value)<=BigInt(last.value);
  first.setCustomValidity(first.value && !valid(first.value)?"Введите допустимый целый ID.":"");
  last.setCustomValidity(last.value && !ordered?"Проверьте конечный ID и порядок границ.":"");
  el("range-summary").textContent=ordered?"Адресов в диапазоне: "+(BigInt(last.value)-BigInt(first.value)+1n).toLocaleString("ru-RU"):"Введите обе границы включительно.";
  return ordered;
}
el("range-field").oninput=rangeSummary;
const jobDownloadSelection=new Map();
function renderJobDownloadSelection(){
  const list=el("job-selected-videos"), picker=el("job-form").elements.download_item;
  list.hidden=!jobDownloadSelection.size;
  list.replaceChildren(...[...jobDownloadSelection].map(([key,{label}])=>{
    const row=node("li");
    const remove=button("Убрать",()=>{
      jobDownloadSelection.delete(key);
      renderJobDownloadSelection();
      loadJobDownloads();
      picker.focus();
    });
    remove.setAttribute("aria-label","Убрать видео "+label);
    row.append(node("span",label),remove);
    return row;
  }));
}
el("job-form").elements.download_item.onchange=event=>{
  const picker=event.currentTarget, option=picker.selectedOptions[0];
  if (!option?.value) return;
  picker.value="";
  if (jobDownloadSelection.has(option.value)) return;
  if (jobDownloadSelection.size>=100) {
    el("download-choices-status").textContent="За один раз можно выбрать до 100 видео.";
    return;
  }
  const [jobId,externalId]=option.value.split("/");
  jobDownloadSelection.set(option.value,{item:{job_id:Number(jobId),external_id:externalId},label:option.text});
  option.remove();
  renderJobDownloadSelection();
};
let downloadLookup=0, downloadTimer;
function loadJobDownloads(){
  const revision=++downloadLookup;
  clearTimeout(downloadTimer);
  const fields=el("job-form").elements;
  if (!el("job-dialog").open || fields.job_type.value!=="download") return;
  const specific=fields.download_scope.value==="selected", select=fields.download_item;
  const params=new URLSearchParams({unqueued:"1",limit:specific?"50":"1"});
  if (specific) params.set("q",fields.download_query.value.trim());
  const status=el("download-choices-status");
  status.textContent="Загружаем список видео…";
  select.replaceChildren(new Option("Выберите видео",""));
  downloadTimer=setTimeout(async()=>{
    try {
      const result=await request("/feed?"+params);
      if (revision!==downloadLookup || !el("job-dialog").open) return;
      if (specific) {
        for (const item of result.items) {
          const value=item.job_id+"/"+item.external_id;
          if (!jobDownloadSelection.has(value)) {
            select.add(new Option([item.external_id,item.title,"#"+item.job_id].filter(Boolean).join(" · "),value));
          }
        }
      }
      status.textContent=result.total
        ?(specific && result.total>result.items.length?"Уточните поиск по ID или названию.":"Готово к постановке в очередь: "+num(result.total))
        :"Нет находок без задания на скачивание.";
    } catch(error) {
      if (revision===downloadLookup && el("job-dialog").open) status.textContent=error.message;
    }
  },specific?200:0);
}
function updateJobMode(){
  const fields=el("job-form").elements;
  const download=fields.job_type.value==="download";
  const specific=download && fields.download_scope.value==="selected";
  const scanFields=el("scan-fields"), downloadFields=el("download-fields"), choices=el("download-item-fields");
  scanFields.disabled=scanFields.hidden=download;
  downloadFields.disabled=downloadFields.hidden=!download;
  choices.disabled=choices.hidden=!specific;
  el("job-submit").textContent=download?"Создать задание на скачивание":"Начать парсинг";
  loadJobDownloads();
}
el("job-form").elements.job_type.onchange=updateJobMode;
el("job-form").elements.download_scope.onchange=updateJobMode;
el("job-form").elements.download_query.oninput=loadJobDownloads;
el("new-job").onclick=()=>{
  const fields=el("job-form").elements;
  fields.job_type.value="scan";
  fields.download_scope.value="all";
  fields.download_query.value="";
  jobDownloadSelection.clear();
  renderJobDownloadSelection();
  fields.worker_ids.replaceChildren(...state.workers.map(w=>new Option(w.name||w.id,w.id)));
  fields.download_worker.replaceChildren(new Option("Все доступные серверы",""),
    ...state.workers.filter(w=>w.enabled && w.stream_download).map(w=>
      new Option((w.name||w.id)+(w.online?"":" · нет связи"),w.id)));
  rangeSummary();
  openDialog("job-dialog");
  updateJobMode();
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
const feed={offset:0,size:25,total:0,selected:new Map(),sending:false};
function resetFeed(){
  feed.offset=0;feed.total=0;feed.selected.clear();
  el("feed-search").value="";
  el("feed-job").replaceChildren(new Option("Все задания",""));
  el("feed-list").replaceChildren();
}
function feedControls(){
  const count=feed.selected.size;
  el("feed-download").disabled=!operate() || !count || feed.sending;
  el("feed-download").textContent="Создать задание на скачивание"+(count?" ("+count+")":"");
  el("feed-prev").disabled=feed.offset===0;
  el("feed-next").disabled=feed.offset+feed.size>=feed.total;
}
async function refreshFeed(generation){
  const job=el("feed-job").value;
  const params=new URLSearchParams({q:el("feed-search").value.trim(),offset:feed.offset,limit:feed.size});
  if(job) params.set("job_id",job);
  const result=await request("/feed?"+params);
  if(generation!==state.generation) return;
  el("feed-job").replaceChildren(new Option("Все задания",""),...result.jobs.map(j=>new Option("#"+j.id+" · "+j.name,j.id)));
  el("feed-job").value=result.jobs.some(j=>String(j.id)===job)?job:"";
  feed.total=result.total;
  if((job && !el("feed-job").value) || (feed.offset && feed.offset>=feed.total)){
    feedNavigate(0);
    return;
  }
  table("feed-list",["Выбор","Видео","Задание","Обнаружено","Скачивание"],result.items.map(item=>{
    const key=item.job_id+"/"+item.external_id;
    const selectable=operate() && item.download_state==="found";
    if(!selectable) feed.selected.delete(key);
    const checkbox=node("input");
    checkbox.type="checkbox";checkbox.disabled=!selectable;checkbox.checked=feed.selected.has(key);
    checkbox.setAttribute("aria-label","Выбрать видео "+item.external_id);
    checkbox.onchange=()=>{
      if(checkbox.checked && feed.selected.size>=100) {
        checkbox.checked=false;
        el("feed-status").textContent="За один раз можно выбрать до 100 видео.";
        return;
      }
      if(checkbox.checked) feed.selected.set(key,{job_id:item.job_id,external_id:item.external_id});
      else feed.selected.delete(key);
      feedControls();
    };
    const link=node("a",item.title?item.external_id+" · "+item.title:item.external_id);
    link.href=item.source_url||"https://kinescope.io/"+item.external_id;link.target="_blank";link.rel="noopener noreferrer";
    const labels={ready:"Готово",unavailable:"Поток недоступен",failed:"Ошибка загрузки",stopped:"Остановлено",
      paused:"На паузе",running:"В работе",queued:"В очереди"};
    const finished=["unavailable","failed","stopped"].includes(item.download_state);
    const status=(finished && streamErrors[item.download_error])||labels[item.download_state]||"Можно проверить поток";
    const actions=node("div",null,"actions");
    actions.append(node("span",status));
    if (item.download_job_id!=null) {
      actions.append(button("Задание №"+item.download_job_id,()=>{
        state.job=item.download_job_id;state.offset=0;selectTab("jobs");
      },"link"));
    }
    if (operate() && finished && item.download_can_retry) {
      actions.append(button(item.download_state==="stopped"?"Продолжить скачивание":"Проверить поток снова",()=>run(async()=>{
        await request("/feed/downloads","POST",{retry:true,items:[{job_id:item.job_id,external_id:item.external_id}]});
      }),"link"));
    }
    if (item.download_state==="ready") actions.append(button("В галерею",()=>{
      gallery.source="job_id:"+item.download_job_id;
      gallery.query="";gallery.offset=0;el("gallery-search").value="";
      selectTab("gallery");
    },"link"));
    return {cells:[checkbox,link,"#"+item.job_id,time(item.ts),actions]};
  }),"Подходящих находок пока нет.");
  el("feed-count").textContent="Страница "+(Math.floor(feed.offset/feed.size)+1)+" · найдено "+num(feed.total);
  feedControls();
}
function feedNavigate(offset){
  feed.offset=offset;state.generation++;refresh();
}
el("feed-search").oninput=()=>feedNavigate(0);
el("feed-job").onchange=()=>feedNavigate(0);
el("feed-prev").onclick=()=>feedNavigate(Math.max(0,feed.offset-feed.size));
el("feed-next").onclick=()=>feedNavigate(feed.offset+feed.size);
el("feed-download").onclick=async()=>{
  const selection=[...feed.selected];
  feed.sending=true;feedControls();
  try {
    const reply=await request("/feed/downloads","POST",{items:selection.map(([,item])=>item)});
    for (const [key] of selection) feed.selected.delete(key);
    el("feed-status").textContent=reply.job_ids.length===1
      ?"Задание №"+reply.job_ids[0]+" поставлено в очередь."
      :"Заданий на скачивание в очереди: "+reply.job_ids.length;
    state.generation++;refresh();
  } catch(error) {
    el("feed-status").textContent=error.message;
  } finally {feed.sending=false;feedControls();}
};

let auditPage=0,auditAnchor=null;
function resetAudit(){auditPage=0;auditAnchor=null;}
function auditChange(delta){
  if (delta===0) resetAudit(); else auditPage=Math.max(0,auditPage+delta);
  state.generation++;el("audit-prev").disabled=el("audit-next").disabled=true;refresh();
}
el("audit-search").oninput=()=>auditChange(0);
el("audit-size").onchange=()=>auditChange(0);
el("audit-prev").onclick=()=>auditChange(-1);
el("audit-next").onclick=()=>auditChange(1);
el("prev").onclick=()=>page(Math.max(0,state.offset-limit)); el("next").onclick=()=>page(state.offset+limit);
el("export").onclick=()=>run(async()=>{
  const params=query();params.set("format","csv");
  const blob=await request(jobPath(state.job)+"/items?"+params,"GET",undefined,state.token,true);
  const url=URL.createObjectURL(blob),a=node("a");
  a.href=url;a.download="job-"+state.job+"-results.csv";a.click();setTimeout(()=>URL.revokeObjectURL(url),30000);
});
logout();
setInterval(()=>refresh(),3000);
