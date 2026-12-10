// Exercise the second-version UI against an isolated local demo with a decodable WebM.
const assert = require("node:assert/strict");
const { once } = require("node:events");
const fs = require("node:fs");
const net = require("node:net");
const os = require("node:os");
const path = require("node:path");
const { spawn } = require("node:child_process");
const { chromium } = require("playwright");

async function waitFor(check, description) {
  let last;
  for (let i=0;i<160;i++) {
    try { if (await check()) return; } catch (error) { last=error; }
    await new Promise(resolve=>setTimeout(resolve,150));
  }
  throw new Error("Timed out: "+description+(last?" ("+(last.cause?.message||last.message)+")":""));
}
async function main() {
  const project=path.resolve(__dirname,".."), state=fs.mkdtempSync(path.join(os.tmpdir(),"video-ui-media-"));
  const sockets=await Promise.all([0,1].map(async()=>{
    const s=net.createServer();s.listen(0,"127.0.0.1");await once(s,"listening");return s;
  }));
  const [port,mockPort]=sockets.map(s=>s.address().port);
  await Promise.all(sockets.map(s=>new Promise(resolve=>s.close(resolve))));
  const origin="http://127.0.0.1:"+port;
  // A private signal file permits graceful cleanup of all supervisor children on Windows.
  const wrapper=`import os,time,threading,_thread,demo
def stop():
    while not os.path.isfile(os.environ["SMOKE_STOP_FILE"]): time.sleep(.1)
    _thread.interrupt_main()
threading.Thread(target=stop,daemon=True).start()
spawn = demo.subprocess.Popen
def launch(args, **kwargs):
    if len(args)>2 and os.path.basename(args[2])=="coordinator.py":
        # Hold only catalog import on demand. Job states, UI and API remain real.
        bootstrap = "import os,coordinator\\nprepare=coordinator.Coordinator.prepare_catalog\\ndef controlled(svc):\\n if not os.path.isfile(os.environ['SMOKE_HOLD_CATALOG']): prepare(svc)\\ncoordinator.Coordinator.prepare_catalog=controlled\\ncoordinator.main()"
        args = [*args[:2], "-c", bootstrap, *args[3:]]
    return spawn(args, **kwargs)
demo.subprocess.Popen = launch
demo.main()`;
  const env={...process.env,PYTHONIOENCODING:"utf-8"};delete env.LAB_KINESCOPE_TOKEN;
  const server=spawn(process.env.LAB_PYTHON||"python",["-c",wrapper,"--state",state,"--port",String(port),
    "--mock-port",String(mockPort),"--catalog","fixtures/preview.json"],{cwd:project,env:{...env,
      SMOKE_STOP_FILE:path.join(state,"finish"),SMOKE_HOLD_CATALOG:path.join(state,"hold-catalog")},windowsHide:true,stdio:["ignore","pipe","pipe"]});
  const stopped=once(server,"exit");let browser;
  let diagnostic="";server.stderr.on("data",data=>{diagnostic=(diagnostic+data.toString()).slice(-1200);});
  server.stdout.on("data",data=>{diagnostic=(diagnostic+data.toString()).slice(-1200);});
  try {
    await waitFor(async()=>fs.existsSync(path.join(state,"credentials.json"))&&(await fetch(origin+"/api/me").then(async response=>{await response.text();return response.status;}))===401,"coordinator");
    const token=JSON.parse(fs.readFileSync(path.join(state,"credentials.json"),"utf8")).admin;
    const read=async route=>{const res=await fetch(origin+"/api/"+route,{headers:{Authorization:"Bearer "+token}});assert.ok(res.ok,route+" HTTP "+res.status);return res.json();};
    await waitFor(async()=>(await read("workers")).length>=3,"initial workers");
    browser=await chromium.launch({headless:true,executablePath:process.env.LAB_CHROMIUM});
    const page=await browser.newPage(), errors=[];
    page.on("pageerror",err=>errors.push(err.message));
    await page.goto(origin);
    await page.locator("#session-button").click();await page.locator("[name=token]").fill(token);
    await page.locator("#auth-form button.primary").click();
    await page.locator("[data-tab=workers]").click();
    const workerChoice=page.locator("#workers-list").getByRole("button",{name:/worker-2/});
    await workerChoice.waitFor();
    assert.ok(await page.locator("#add-server").isHidden());
    await page.locator("#preview-server-form").click();
    const preview = page.locator("#server-form");
    await preview.getByText("Предпросмотр.",{exact:false}).waitFor();
    await preview.locator('[name=host]').fill("192.0.2.20");
    await preview.locator('[name=password]').fill("test-preview");
    await preview.locator('[name=auth_type]').selectOption("key");
    await preview.locator('[name=private_key]').waitFor();
    assert.ok(await preview.locator('[name=password]').isHidden());
    assert.ok(await preview.locator("#server-submit").isDisabled());
    await preview.getByRole("button",{name:"Отмена",exact:true}).click();
    await page.locator("#preview-server-form").click();
    assert.equal(await preview.locator('[name=host]').inputValue(),"");
    assert.equal(await preview.locator('[name=password]').inputValue(),"");
    await preview.getByRole("button",{name:"Отмена",exact:true}).click();
    assert.equal((await read("workers")).length,3);
    await workerChoice.focus();
    await workerChoice.press("Enter");
    assert.equal(await page.locator("#worker-title").textContent(),"worker-2");
    assert.equal(await workerChoice.getAttribute("aria-pressed"),"true");
    assert.ok(await workerChoice.evaluate(element=>element===document.activeElement));
    await page.locator("#worker-charts svg").first().waitFor();
    await page.locator("#metric-window").selectOption("3600");
    await page.locator('#worker-charts svg[aria-label*="60 минут"]').first().waitFor();
    async function create(name,mode,range) {
      await page.locator("[data-tab=jobs]").click();
      const response=await fetch(origin+"/api/jobs",{method:"POST",
        headers:{Authorization:"Bearer "+token,"Content-Type":"application/json"},
        body:JSON.stringify({name,source_mode:mode,...(range?{range}:{}),
          ...(mode==="range"?{}:{project_id:"browser-test"})})});
      assert.ok(response.ok);
      await page.locator("#jobs-list").getByRole("button",{name,exact:true}).click();
      await page.locator("#job-title").filter({hasText:name}).waitFor();
    }
    const action=name=>page.locator("#job-actions").getByRole("button",{name,exact:true});
    await create("Проверка WebM","range","[8,8]");await action("Запустить").click();
    await waitFor(async()=>(await read("gallery")).total===1,"local WebM saved by worker");
    await page.locator("[data-tab=gallery]").click();
    const mediaJob=(await read("jobs"))[0];
    await page.locator("#gallery-source").selectOption("job_id:"+mediaJob.id);
    const card=page.locator(".gallery-item").filter({hasText:"Проверка воспроизведения"});
    await card.locator(".gallery-preview canvas").waitFor();
    await card.getByRole("button",{name:"Смотреть"}).click();
    await page.waitForFunction(()=>{const v=document.getElementById("gallery-player");return v.readyState>=2&&v.currentTime>0;});
    const duration=await page.locator("video").evaluate(v=>v.duration);
    assert.ok(duration>=4.9&&duration<=5.2,"expected five seconds of decodable video");
    await page.locator("video").evaluate(v=>{v.pause();v.currentTime=3;});
    await page.waitForFunction(()=>{const v=document.querySelector("video");return !v.seeking&&v.currentTime>=2.95;});
    const [download]=await Promise.all([page.waitForEvent("download"),page.locator("#video-download").click()]);
    assert.deepEqual(fs.readFileSync(await download.path()),fs.readFileSync(path.join(project,"fixtures/preview.webm")));
    await page.locator("#video-dialog [data-close]").click();
    await page.locator("#gallery-search").fill("несуществующее");
    await page.locator("#gallery-status").filter({hasText:"По вашему запросу видео не найдены."}).waitFor();
    await create("Проверка каталога","kinescope_project");
    await action("Запустить").click();
    await page.locator("#job-failure").filter({hasText:/не настроен токен Kinescope/}).waitFor();
    assert.equal((await read("jobs"))[0].catalog_error,"missing_kinescope_token");
    // Hold the test catalog importer so that an operator has time to stop real validation.
    fs.writeFileSync(path.join(state,"hold-catalog"),"");
    await create("Остановка каталога","kinescope_range","[2,7]");
    const job=(await read("jobs"))[0];assert.equal(job.source_mode,"kinescope_range");
    await action("Запустить").click();
    await page.locator("#job-state").filter({hasText:/Проверка параметров/}).waitFor();
    assert.equal((await read("jobs/"+job.id)).status,"validating");
    await action("Остановить").click();await page.locator("#confirm-form button.danger").click();
    await waitFor(async()=>(await read("jobs/"+job.id)).status==="stopped","stop from validating display");
    const pathOnDisk=(await read("jobs/"+mediaJob.id+"/items"))[0].file.storage_path;
    const queueRow=page.locator("#jobs-list tbody tr").filter({hasText:"Проверка WebM"});
    await queueRow.locator("td").nth(2).click();
    await page.locator("#job-title").filter({hasText:"Проверка WebM"}).waitFor();
    assert.ok(await queueRow.evaluate(row=>row.classList.contains("selected")));
    await action("Настройки").click();
    await page.locator("#delete-job").click();
    await page.locator("#confirm-dialog [data-close]").click();
    assert.ok(fs.existsSync(pathOnDisk));
    await action("Настройки").click();
    await page.locator("#delete-job").click();
    await page.locator("#confirm-form button.danger").click();
    await waitFor(async()=>(await read("gallery")).total===0,"job deleted");
    assert.ok(!fs.existsSync(pathOnDisk));
    assert.equal(await page.getByRole("button",{name:"Настройки Kinescope",exact:true}).count(),0);
    const saved=await fetch(origin+"/api/settings/kinescope",{method:"POST",
      headers:{Authorization:"Bearer "+token,"Content-Type":"application/json"},
      body:JSON.stringify({token:"demo-provider-settings-test"})});
    assert.ok(saved.ok);
    await waitFor(async()=>(await read("settings/kinescope")).configured,"provider configuration saved");
    await waitFor(async()=>(await read("workers")).every(w=>w.workspace_kinescope),"workers picked up provider settings");
    assert.deepEqual(errors,[]);
    console.log("Passed local worker heartbeat, hidden manual worker creation, three source modes, catalog failure, stop control, WebM playback ("+duration+"s), seek, byte-identical download and search.");
  } catch (err) {
    if(diagnostic) console.error(diagnostic);
    throw err;
  } finally {
    if(browser) await browser.close();
    fs.writeFileSync(path.join(state,"finish"),"");await stopped;
    if(path.dirname(state)===os.tmpdir()&&path.basename(state).startsWith("video-ui-media-")) fs.rmSync(state,{recursive:true});
  }
}
main().catch(err=>{console.error(err.message);process.exitCode=1;});
