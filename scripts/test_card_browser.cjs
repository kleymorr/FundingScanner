const {chromium}=require('playwright');
const fs=require('node:fs');
const assert=require('node:assert/strict');
const path=require('node:path');
const root=path.resolve(__dirname,'..');
const directory=path.join(root,'var/analyses',new Date().toISOString().replace(/[-:.]/g,'')+'_local_card');
fs.mkdirSync(directory,{recursive:true});
const base='http://127.0.0.1:55800';
(async()=>{
  const browser=await chromium.launch({executablePath:'/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
    headless:true,args:['--disable-gpu','--disable-background-networking','--disable-component-update','--no-first-run']});
  const context=await browser.newContext({viewport:{width:1440,height:1200},deviceScaleFactor:1});
  const unexpected=[];const errors=[];
  await context.route('**/*',route=>{
    if(route.request().url().startsWith(base+'/'))return route.continue();
    unexpected.push(route.request().url());return route.abort();
  });
  const page=await context.newPage();page.on('pageerror',error=>errors.push(error.message));
  try{
    await page.goto(base);await page.waitForFunction(()=>document.querySelector('#card').getAttribute('aria-busy')==='false');
    assert.equal(await page.locator('#score-value').innerText(),'—');
    assert.match(await page.locator('#archive-date').innerText(),/01\.11\.2026/);
    assert.match(await page.locator('#availability').innerText(),/комиссии/i);
    assert.equal(await page.locator('#fee-binance').inputValue(),'');
    await page.screenshot({path:path.join(directory,'desktop.png'),fullPage:true});
    const response=await context.request.post(base+'/api/card',{headers:{Origin:base},data:{
      fees:{binance:'0.05',bybit:'0.05'},hours:8,mode:'combined'}});
    assert.equal(response.status(),200);const expected=await response.json();
    assert.equal(expected.historical,true);assert.equal(expected.live_eligible,false);
    await page.locator('#fee-binance').fill('0,05');await page.locator('#fee-bybit').fill('0.05');
    await page.locator('#fee-form button[type=submit]').click();
    await page.waitForFunction(()=>document.querySelector('#score-value').textContent!=='—');
    await page.locator('[data-hours="8"]').click();
    await page.waitForFunction(()=>document.querySelector('[data-hours="8"]').getAttribute('aria-pressed')==='true');
    assert.equal(await page.locator('#score-value').innerText(),expected.score);
    await page.locator('[data-mode="funding"]').click();
    await page.waitForFunction(()=>document.querySelector('[data-mode="funding"]').getAttribute('aria-pressed')==='true');
    assert.equal(await page.locator('#score-value').innerText(),expected.percentages.funding_contribution);
    await page.locator('#swap').click();await page.waitForFunction(()=>document.querySelector('#long-name').textContent==='Bybit');
    assert.equal(await page.locator('#short-name').innerText(),'Binance');
    assert.ok(!(await page.locator('#long-funding').innerText()).startsWith('+'));
    const oldScore=await page.locator('#score-value').innerText();
    await page.locator('#fee-binance').fill('-1');await page.locator('#fee-form button[type=submit]').click();
    await page.locator('#error').waitFor({state:'visible'});
    assert.equal(await page.locator('#score-value').innerText(),oldScore);
    assert.match(await page.locator('#error').innerText(),/предыдущий результат/);
    await page.locator('#reset').click();await page.waitForFunction(()=>document.querySelector('#fee-binance').value==='');
    assert.equal(await page.locator('#fee-binance').inputValue(),'');
    await page.locator('[data-mode="combined"]').click();await page.waitForFunction(()=>document.querySelector('#score-value').textContent==='—');
    assert.match(await page.locator('#archive-age').innerText(),/моменту снимка/);
    for(const [url,options,status] of [
      ['/api/card',{headers:{Origin:'https://external.invalid'},data:{}},403],
      ['/api/card',{headers:{Origin:base},data:{hours:2}},400],
      ['/internal/stop',{},403]]){
      const r=await context.request.post(base+url,options);assert.equal(r.status(),status);
    }
    assert.equal((await context.request.get(base+'/health',{headers:{Host:'external.invalid'}})).status(),403);
    assert.equal((await context.request.get(base+'/%2e%2e/.local/credentials.json')).status(),404);
    await page.reload();await page.waitForFunction(()=>document.querySelector('#card').getAttribute('aria-busy')==='false');
    assert.equal(await page.locator('#fee-binance').inputValue(),'');assert.equal(await page.locator('#score-value').innerText(),'—');
    const links=await page.locator('.leg-heading a').evaluateAll(nodes=>nodes.map(node=>node.href));
    assert.ok(links.includes('https://www.binance.com/en/futures/BTCUSDT'));
    assert.ok(links.includes('https://www.bybit.com/trade/usdt/BTCUSDT'));
    await page.setViewportSize({width:390,height:844});
    assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=window.innerWidth),true);
    await page.evaluate(()=>new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(resolve))));
    assert.equal(await page.locator('.funding-row dd').evaluateAll(nodes=>nodes.every(node=>node.getBoundingClientRect().right<=node.closest('.leg').getBoundingClientRect().right-7)),true);
    await page.screenshot({path:path.join(directory,'mobile-viewport.png')});
    const mobileHeight=await page.evaluate(()=>document.documentElement.scrollHeight);
    await page.setViewportSize({width:390,height:mobileHeight});
    await page.evaluate(()=>new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(resolve))));
    await page.screenshot({path:path.join(directory,'mobile.png')});
    await page.locator('.assumptions').first().locator('summary').click();
    assert.equal(await page.locator('.assumptions').first().getAttribute('open'),'');
    assert.equal(errors.length,0,errors.join('\n'));assert.deepEqual(unexpected,[]);
    const report={result:'PASS',directory,checks:['archive and unknown fees','fees are temporary',
      '1/8h results from server calculator','direction switch','selected score matches calculation',
      'invalid fees retain previous result','reset/reload never persists fees','mobile has no horizontal overflow',
      'details keyboard-native disclosure','no external page requests','no JS errors',
      'foreign origin/host and unauthorized stop rejected','path traversal rejected'],screenshots:['desktop.png','mobile.png']};
    fs.writeFileSync(path.join(directory,'browser-check.json'),JSON.stringify(report,null,2)+'\n');
    process.stdout.write(JSON.stringify(report,null,2)+'\n');
  }catch(error){
    await page.screenshot({path:path.join(directory,'failure.png'),fullPage:true}).catch(()=>{});
    process.stderr.write(directory+'\n');throw error;
  }finally{await browser.close();}
})().catch(error=>{process.stderr.write(error.stack+'\n');process.exitCode=1;});
