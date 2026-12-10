// Optional browser acceptance check. Requires Playwright and a Chromium installation.
const { chromium } = require("playwright");
const { spawn } = require("node:child_process");
const crypto = require("node:crypto");
const fs = require("node:fs");
const net = require("node:net");
const os = require("node:os");
const path = require("node:path");
const { once } = require("node:events");
const assert = require("node:assert/strict");

async function main() {
  const socket = net.createServer();
  socket.listen(0, "127.0.0.1");
  await once(socket, "listening");
  const port = socket.address().port;
  await new Promise(resolve => socket.close(resolve));
  const state = fs.mkdtempSync(path.join(os.tmpdir(), "video-lab-ui-"));
  const secret = () => crypto.randomBytes(32).toString("hex");
  const admin = secret();
  const workerToken = secret();
  const server = spawn(process.env.LAB_PYTHON || "python", [
    "coordinator.py", "--port", String(port), "--db", path.join(state, "test.sqlite")
  ], { cwd: path.resolve(__dirname, ".."), windowsHide: true, env: {
    ...process.env, LAB_ADMIN_TOKEN: admin, LAB_OPERATOR_TOKEN: secret(),
    LAB_VIEWER_TOKEN: secret(), LAB_WORKER_TOKENS: JSON.stringify({w: workerToken}), LAB_KINESCOPE_ONLY: "1"
  } });
  const stopped = once(server, "exit");
  let browser;
  try {
    const origin = "http://127.0.0.1:" + port;
    let ready = false;
    for (let i = 0; i < 80 && !ready; i++) {
      try { ready = (await fetch(origin+"/api/me").then(async response=>{await response.text();return response.status;}))===401; } catch {}
      if (!ready) await new Promise(resolve => setTimeout(resolve, 100));
    }
    assert.ok(ready, "coordinator did not become ready");
    const registered = await fetch(origin + "/api/workers/register", { method: "POST",
      headers: { Authorization: "Bearer " + workerToken, "Content-Type": "application/json" },
      body: JSON.stringify({id: "w", storage_path: state, threads: 2, public_scan: true}) });
    assert.ok(registered.ok);
    browser = await chromium.launch({ headless: true, executablePath: process.env.LAB_CHROMIUM });
    const page = await browser.newPage();
    const errors = [];
    page.on("pageerror", error => errors.push(error.message));
    await page.goto(origin);
    await page.locator("#session-button").click();
    await page.locator("input[name=token]").fill(admin);
    await page.locator("#auth-form button.primary").click();
    assert.equal(await page.getByRole("button",{name:"Настройки Kinescope",exact:true}).count(),0);
    await page.locator("#new-job").click();
    await page.locator("[name=name]").fill("Проверка интерфейса");
    await page.locator("[name=range_start]").fill("1");
    await page.locator("[name=range_end]").fill("4");
    await page.locator("#job-form [name=check_rps]").fill("8");
    await page.locator("#job-form [name=download_rps]").fill("3");
    await page.locator("#job-form button.primary").click();
    await page.locator("#job-title").filter({ hasText: "Проверка интерфейса" }).waitFor();
    await page.locator("#job-actions").getByRole("button", {name:"Настройки",exact:true}).click();
    assert.equal(await page.locator("#settings-form [name=check_rps]").inputValue(), "8");
    await page.locator("#settings-form [name=download_rps]").fill("2");
    await page.locator("#settings-form button.primary").click();
    await page.locator("#settings-dialog").waitFor({state:"hidden"});
    const read = async path => (await fetch(origin + "/api/" + path, {headers:{Authorization:"Bearer " + admin}})).json();
    assert.equal((await read("jobs"))[0].download_rps, 2);
    const scan=(await read("jobs"))[0];
    assert.equal(scan.source_mode,"kinescope_scan");
    assert.deepEqual([scan.range_start,scan.range_end],[1,4]);
    await page.getByRole("button",{name:"Лента",exact:true}).click();
    await page.locator("#feed-count").filter({hasText:"найдено 0"}).waitFor();
    assert.ok(await page.locator("#new-job").isHidden());
    const workerPost = async (action, payload) => {
      const response = await fetch(origin + "/api/workers/w/" + action, {
        method: "POST", headers: {Authorization: "Bearer " + workerToken, "Content-Type": "application/json"},
        body: JSON.stringify(payload)
      });
      const result = await response.json();
      assert.ok(response.ok, JSON.stringify(result));
      return result;
    };
    const {chunk} = await workerPost("lease", {});
    const lease = {chunk_id: chunk.id, attempt: chunk.attempt};
    await workerPost("progress", {...lease, external_id: 1, status: "found",
      metadata: {title: "Публичное видео", download_allowed: false}});
    await workerPost("progress", {...lease, external_id: 2, status: "found", metadata: {title: "Второе видео"}});
    await workerPost("progress", {...lease, external_id: 3, status: "found", metadata: {title: "Третье видео"}});
    await workerPost("progress", {...lease, external_id: 4, status: "found", metadata: {title: "Четвёртое видео"}});
    await workerPost("complete",lease);
    await page.locator("#feed-search").fill("Публичное видео");
    await page.getByRole("checkbox", {name: "Выбрать видео 1"}).check();
    await page.getByRole("button", {name: "Создать задание на скачивание (1)", exact: true}).click();
    await page.locator("#feed-status").getByText("поставлено в очередь", {exact: false}).waitFor();
    const download = (await read("jobs")).find(job => job.source_mode === "kinescope_download");
    assert.ok(download);
    await page.locator("#feed-list").getByRole("button", {name: "Задание №" + download.id, exact: true}).click();
    await page.locator("#job-title").filter({hasText: "Скачать видео 1"}).waitFor();
    await page.getByText("Ожидает сервер с поддержкой потокового скачивания", {exact:true}).waitFor();
    const stoppedDownload = await fetch(origin + "/api/jobs/" + download.id + "/stop", {
      method: "POST", headers: {Authorization: "Bearer " + admin, "Content-Type": "application/json"}, body: "{}"
    });
    assert.ok(stoppedDownload.ok);
    await page.locator("#job-state").filter({hasText:"Остановлено"}).waitFor();
    await page.locator("#job-actions").getByRole("button", {name:"Продолжить",exact:true}).click();
    await page.locator("#job-state").filter({hasText:"В работе"}).waitFor();
    await page.locator("[data-tab=workers]").click();
    await page.locator("#workers-view").waitFor();
    assert.ok(await page.locator("#new-job").isHidden());
    assert.ok(await page.locator("#preview-server-form").isHidden());
    await page.locator("#add-server").click();
    const serverForm = page.locator("#server-form");
    await serverForm.locator('[name=host]').waitFor();
    await serverForm.locator('[name=password]').waitFor();
    await serverForm.locator('[name=auth_type]').selectOption("key");
    await serverForm.locator('[name=private_key]').waitFor();
    await serverForm.getByRole("button",{name:"Установить через Ansible",exact:true}).waitFor();
    assert.ok(await serverForm.locator("#server-submit").isEnabled());
    await serverForm.getByRole("button",{name:"Отмена",exact:true}).click();
    await page.getByRole("button",{name:"Настройки узла"}).click();
    await page.locator("#settings-form [name=worker_rps]").fill("7");
    await page.locator("#settings-form [name=check_rps]").fill("4");
    await page.locator("#settings-form button.primary").click();
    await page.locator("#settings-dialog").waitFor({state:"hidden"});
    assert.equal((await read("workers/w")).worker_rps, 7);
    await page.getByText("Нет измерений за этот период",{exact:true}).first().waitFor();
    await workerPost("heartbeat",{stream_download:true,metrics:{cpu_percent:0,
      ram_used_bytes:512,ram_total_bytes:1024,free_space_gb:12,total_space_gb:16,
      processed_per_second:7,download_bytes_per_second:1048576,active_downloads:1}});
    await page.getByText("Потоковое скачивание доступно",{exact:true}).waitFor();
    assert.ok(await page.locator("#worker-stream.good").isVisible());
    const charts=page.locator("#worker-charts");
    await charts.getByRole("img",{name:/Загрузка CPU.*0 %/}).waitFor();
    await charts.getByRole("img",{name:/Занято на диске.*25 %/}).waitFor();
    assert.equal(await charts.getByRole("img").count(),6);
    await page.locator("[data-tab=jobs]").click();
    const form=page.locator("#job-form");
    await page.locator("#new-job").click();
    await form.getByLabel("Тип задания").selectOption("download");
    assert.ok(await form.locator("[name=range_start]").isHidden());
    await form.getByLabel("Видео для скачивания").selectOption("selected");
    const search=form.getByLabel("Поиск по ID или названию");
    const picker=form.locator("[name=download_item]");
    const selection=form.getByRole("list",{name:"Выбранные видео"});
    await search.fill("Второе видео");
    await picker.selectOption(scan.id+"/2");
    await selection.getByText("Второе видео",{exact:false}).waitFor();
    assert.equal(await picker.inputValue(),"");
    assert.equal(await picker.locator('option[value="'+scan.id+'/2"]').count(),0);
    await search.fill("Третье видео");
    await picker.selectOption(scan.id+"/3");
    assert.equal(await selection.getByRole("listitem").count(),2);
    await selection.getByRole("button",{name:/Убрать видео 3 · Третье видео/}).click();
    assert.equal(await selection.getByRole("listitem").count(),1);
    await search.fill("Четвёртое видео");
    await picker.selectOption(scan.id+"/4");
    assert.equal(await selection.getByRole("listitem").count(),2);
    await form.getByLabel("Сервер для скачивания").selectOption("w");
    await form.locator("#job-submit").click();
    await page.locator("#job-title").filter({hasText:"Скачать видео 2"}).waitFor();
    const selectedDownloads=(await read("jobs")).filter(job=>job.source_mode==="kinescope_download");
    assert.deepEqual(selectedDownloads.map(job=>job.range_start).sort((a,b)=>a-b),[1,2,4]);
    for (const id of [2,4]) assert.deepEqual(selectedDownloads.find(job=>job.range_start===id).worker_ids,["w"]);

    await page.locator("#new-job").click();
    await form.getByLabel("Тип задания").selectOption("download");
    assert.equal(await form.getByLabel("Видео для скачивания").inputValue(),"all");
    assert.equal(await form.getByLabel("Сервер для скачивания").inputValue(),"");
    await form.locator("#job-submit").click();
    await page.locator("#job-title").filter({hasText:"Скачать видео 3"}).waitFor();
    const downloads=(await read("jobs")).filter(job=>job.source_mode==="kinescope_download");
    assert.equal(downloads.length,4);
    assert.deepEqual(downloads.find(job=>job.name==="Скачать видео 3").worker_ids,[]);
    await page.locator("[data-tab=audit]").click();
    await page.locator("#audit-list").getByText("download.queue", { exact: true }).first().waitFor();
    await page.setViewportSize({ width: 390, height: 844 });
    await page.locator("[data-tab=jobs]").click();
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
    assert.deepEqual(errors, []);
    console.log("Passed login, scan and download jobs, workers, audit and mobile layout.");
  } finally {
    if (browser) await browser.close();
    server.kill();
    await stopped;
    if (path.dirname(state) === os.tmpdir() && path.basename(state).startsWith("video-lab-ui-")) {
      fs.rmSync(state, { recursive: true });
    }
  }
}

main().catch(error => { console.error(error.message); process.exitCode = 1; });
