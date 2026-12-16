'use strict';
const el=id=>document.getElementById(id);
const apiFetch=(...args)=>window.FundingAuth?window.FundingAuth.fetch(...args):fetch(...args);
let model=null, appliedFees=null, serial=0, pending=0, lastLiveResponse=0;
let settingsVenues=['binance','bybit'];
let settingsRevision=null,settingsDirty=false,settingsBusy=false;
const zone='Asia/Bishkek';
const dateTime=ms=>ms==null?'Неизвестно':new Intl.DateTimeFormat('ru-RU',{timeZone:zone,day:'2-digit',month:'2-digit',year:'numeric',hour:'2-digit',minute:'2-digit',second:'2-digit',hour12:false}).format(new Date(ms));
const price=value=>value==null?'—':new Intl.NumberFormat('ru-RU',{minimumFractionDigits:2,maximumFractionDigits:2}).format(Number(value));
function duration(seconds){
  if(seconds==null)return '—';
  const h=Math.floor(seconds/3600),m=Math.floor(seconds%3600/60),s=Math.floor(seconds%60);
  return [h,m,s].map(n=>String(n).padStart(2,'0')).join(':');
}
function age(ms){
  const seconds=Math.max(0,Math.floor(ms/1000));
  if(seconds>=86400)return `${Math.floor(seconds/86400)} д ${Math.floor(seconds%86400/3600)} ч`;
  if(seconds>=3600)return `${Math.floor(seconds/3600)} ч ${Math.floor(seconds%3600/60)} мин`;
  return `${Math.floor(seconds/60)} мин ${seconds%60} с`;
}
function setValue(id,value){
  const node=el(id);node.textContent=value??'—';
  node.classList.toggle('negative',typeof value==='string'&&value.startsWith('−'));
  node.classList.toggle('positive',typeof value==='string'&&value.endsWith('%')&&!value.startsWith('−')&&value!=='0%');
}
const listingNodes=new Map();
let pinIds=new Set(),pinRows=[],pinBusy=false,pinRequests=0,pinSerial=0,lastPinsResponse=0;
const pinNodes=new Map();
function textNode(tag,text,className){const node=document.createElement(tag);node.textContent=text;if(className)node.className=className;return node;}
function benefitLabel(row){
 const p=row?.percentages;
 if(!row||row.data_status!=='fresh')return 'Нет свежих данных';
 if(p?.convergence_after_fees==null||p?.funding_contribution==null||p?.combined==null)return 'Нужны данные и комиссии';
 const positive=value=>typeof value==='string'&&!/^[−-]/.test(value)&&/[1-9]/.test(value);
 if(!positive(p.combined))return 'Нет выгоды по сценарию';
 const convergence=positive(p.convergence_after_fees),funding=positive(p.funding_contribution);
 return convergence&&funding?'Оба фактора':convergence?'Схождение цен':funding?'Фандинг':'Нет выгоды по сценарию';
}
function displayNotice(text){return text.replace(/из завершённого архива/g,'из сохранённых данных');}
function renderBenefit(node,row){
 const label=benefitLabel(row);node.textContent=label;
 node.classList.toggle('neutral',!['Оба фактора','Схождение цен','Фандинг'].includes(label));
}
function showPage(){
 const settings=location.hash==='#/settings',detail=location.hash==='#/detail';
 el('home-page').hidden=settings||detail;el('settings-page').hidden=!settings;el('detail-page').hidden=!detail;
 el('open-settings').hidden=settings;
 document.title=settings?'FundingScanner · настройки':detail?'FundingScanner · подробности':'FundingScanner · связки';
 const back=window.Telegram?.WebApp?.BackButton;
 if(back){if(settings||detail)back.show();else back.hide();}
 window.scrollTo({top:0,behavior:'instant'});
}
window.addEventListener('hashchange',showPage);
window.Telegram?.WebApp?.BackButton?.onClick(()=>{location.hash='#/';});
showPage();
async function openDetail(asset,direction,source){
 if(await load({asset,direction,source})){
  location.hash='#/detail';showPage();el('detail-heading').focus({preventScroll:true});
 }
}
function renderListStatus(data){
 const listing=data.listing;if(!listing)return;
 const running=data.collector_status==='running';
 const label=el('list-status');
 label.classList.toggle('feed-unavailable',!running||data.data_status!=='fresh');
 if(!running){
  label.textContent=['collector_stopped','no_publisher'].includes(data.cache_reason)?'Обновления остановлены. Свежих связок пока нет':'Обновления недоступны. Свежих связок пока нет';
 }else if(data.data_status!=='fresh')label.textContent='Данные устарели или неполны. Свежих связок пока нет';
 else label.textContent=listing.items.length?`${listing.items.length} связки прошли проверки.`:'Сейчас нет связок, прошедших все проверки.';
 el('diagnostic-section').hidden=!running||!listing.diagnostics.length;
 el('search-details').hidden=!running||!listing.excluded.length;
 el('list-excluded').textContent=running?listing.excluded.map(row=>`${row.asset}: ${row.reason}`).join(' '):'';
}
function compactLeg(leg){
 const block=document.createElement('div');
 const link=textNode('a',`${leg.role==='long'?'Лонг':'Шорт'} · ${leg.name}`);link.href=leg.url;link.target='_blank';link.rel='noopener noreferrer';
 block.append(link,textNode('p',`${leg.role==='long'?'Ask':'Bid'} ${price(leg.role==='long'?leg.ask:leg.bid)}`,'entry-price'),
  textNode('p',`Фандинг ${leg.funding??'—'}`,'compact-funding'),textNode('p',`До расчёта: ${duration(leg.countdown_seconds)}`,'funding-countdown'));
 return block;
}
function renderListing(data){
 const listing=data.listing;if(!listing)return;
 const focused=document.activeElement,restoreFocus=focused?.classList.contains('open-opportunity');
 const activeIds=new Set();
 for(const [target,rows,diagnostic] of [['opportunity-list',listing.items,false],['diagnostic-list',listing.diagnostics,true]]){
  const parent=el(target);
  rows.forEach((row,index)=>{
   activeIds.add(row.id);
   let card=listingNodes.get(row.id);
   if(!card){
    card=document.createElement('article');card.className='opportunity-card';card.dataset.opportunity=row.id;
    const title=textNode('h3','');title.className='opportunity-title';card.append(title);
    card.append(textNode('p','','opportunity-status'),textNode('p','','benefit-badge'));
    const score=document.createElement('div');score.className='opportunity-score';score.append(textNode('span',''),textNode('strong',''));card.append(score);
    card.append(textNode('div','','opportunity-legs'),textNode('p','','opportunity-notice'));
    const button=textNode('button','Подробности','open-opportunity');button.type='button';
    button.addEventListener('click',()=>openDetail(row.asset,row.direction,'live'));
    card.append(button);
    const pin=textNode('button','Закрепить','pin-toggle');pin.type='button';pin.dataset.pinId=row.id;
    pin.addEventListener('click',()=>mutatePin(row.asset,row.direction,!pinIds.has(row.id)));card.append(pin);
    listingNodes.set(row.id,card);
   }
   card.querySelector('h3').textContent=`${row.asset} / USDT · бессрочный`;
   card.querySelector('.opportunity-status').textContent=diagnostic?'Не пригодна для поиска':'Свежие данные';
   renderBenefit(card.querySelector('.benefit-badge'),row);
   const score=card.querySelector('.opportunity-score');score.firstChild.textContent=`${row.mode_label} · ${row.hours} ${row.hours===1?'час':'часов'}`;
   score.lastChild.textContent=row.score??'—';score.lastChild.classList.toggle('negative',!!row.score?.startsWith('−'));
   const legs=card.querySelector('.opportunity-legs');legs.replaceChildren();
   for(const leg of row.legs)legs.append(compactLeg(leg));
   const notice=card.querySelector('.opportunity-notice');
   notice.textContent=diagnostic?'Нужны данные или комиссии — подробнее в карточке.':'';notice.hidden=!diagnostic;
   const button=card.querySelector('button');button.setAttribute('aria-pressed',String(row.asset===data.asset&&row.direction===data.direction));
   if(parent.children[index]!==card)parent.insertBefore(card,parent.children[index]??null);
  });
  for(const child of Array.from(parent.children))if(!rows.some(row=>row.id===child.dataset.opportunity))child.remove();
 }
 for(const [id,node] of listingNodes)if(!activeIds.has(id)){node.remove();listingNodes.delete(id);}
 if(restoreFocus&&document.contains(focused))focused.focus({preventScroll:true});
 el('list-heading').textContent='Межбиржевые связки';
 el('diagnostic-heading').textContent=`Требуют проверки · ${listing.diagnostics.length}`;
 renderListStatus(data);
 updatePinButtons();
}
function render(data,fillFees=false){
  if(data.historical)throw new Error('Текущие рыночные данные недоступны');
  model=data;
  el('detail-asset').textContent=data.asset;
  el('detail-icon').textContent=data.asset==='BTC'?'₿':data.asset==='ETH'?'Ξ':data.asset.slice(0,2);
  el('detail-heading').textContent=`Подробности · ${data.asset} · лонг ${data.legs[0].name} / шорт ${data.legs[1].name}`;
  el('card').setAttribute('aria-label',`Карточка связки ${data.asset}`);
  renderListing(data);
  lastLiveResponse=performance.now();
  const statusLabels={fresh:'Свежие данные',stale:'Данные устарели или неполны',unavailable:'Обновления недоступны'};
  el('data-heading').textContent='Наблюдение за рынком';
  el('data-label').textContent=statusLabels[data.data_status]??'Статус неизвестен';
  el('data-tag').textContent=statusLabels[data.data_status]??'Статус неизвестен';
  el('scenario-heading').textContent='Сценарий по последним данным';
  renderBenefit(el('detail-benefit'),data);
  el('snapshot-date').textContent=`Проверка: ${dateTime(data.as_of_ms)} · Бишкек (UTC+6)`;
  el('data-age').textContent=`Последнее обновление: ${dateTime(data.published_ms)}. При потере связи показаны последние значения с их давностью.`;
  for(const leg of data.legs){
    const side=leg.role;
    el(`${side}-name`).textContent=leg.name;el(`${side}-link`).href=leg.url;
    setValue(`${side}-${side==='long'?'ask':'bid'}`,price(side==='long'?leg.ask:leg.bid));setValue(`${side}-funding`,leg.funding);
    el(`${side}-interval`).textContent=leg.interval_minutes?`каждые ${leg.interval_minutes/60} ч`:'интервал неизвестен';
    el(`${side}-next`).textContent=leg.next_funding_ms?`${dateTime(leg.next_funding_ms).slice(0,10)} · ${dateTime(leg.next_funding_ms).slice(-8,-3)}`:'Расписание неизвестно';
    el(`${side}-countdown`).textContent=`До расчёта: ${duration(leg.countdown_seconds)}`;
    el(`${side}-turnover`).textContent=leg.turnover==null?'Неизвестен':`${price(leg.turnover)} USDT`;
    if(leg.turnover_window_end_ms)el(`${side}-turnover`).textContent+=` · до ${dateTime(leg.turnover_window_end_ms)}`;
    const q=leg.quote_age_at_snapshot_ms,f=leg.funding_age_at_snapshot_ms;
    el(`${side}-age`).textContent=`Котировки: ${statusLabels[leg.quality.quotes.status]??'неполные данные'}, источник ${leg.quality.quotes.source_age_ms==null?'—':(leg.quality.quotes.source_age_ms/1000).toFixed(1)+' с'} назад. Фандинг: ${statusLabels[leg.quality.funding.status]??'неполные данные'}, подтверждение ${f==null?'—':(f/1000).toFixed(1)+' с'} назад.`;
  }
  const p=data.percentages;
  setValue('entry-spread',p.entry_spread);setValue('exit-spread',p.exit_spread_now);
  setValue('price-result',p.convergence_after_fees);setValue('funding-result',p.funding_contribution);setValue('combined-result',p.combined);
  const delta=p.funding_rate_difference;
  setValue('rate-difference',delta==null?null:delta.replace('%',' п.п.'));
  setValue('score-value',data.score);
  el('score-label').textContent=`${data.mode_label} · ${data.hours===1?'1 час':'8 часов'}`;
  el('score-note').textContent=data.score==null?'Для этого результата нужны полные данные и комиссии':'Сценарий, не гарантия прибыли';
  el('availability').textContent=data.notices.length?data.notices.map(displayNotice).join(' '):'Данные прошли проверки. Результат является сценарием.';
  for(const button of document.querySelectorAll('[data-hours]'))button.setAttribute('aria-pressed',Number(button.dataset.hours)===data.hours?'true':'false');
  el('common-price').textContent=data.common_exit_price?`${price(data.common_exit_price)} USDT`:'не определена';
  el('events-text').textContent=`Выплат за период: лонг ${data.events.long?.length??'не определено'}, шорт ${data.events.short?.length??'не определено'}. Каждое расписание учитывается отдельно.`;
  const fees=data.legs.map(leg=>`${leg.name} ${data.fees_for_view[leg.exchange]??'не задана'}`);
  el('fees-text').textContent=`За исполнение: ${fees.join(', ')}.`;
  el('time-details').replaceChildren();
  for(const leg of data.legs){
    const title=document.createElement('strong');title.textContent=leg.name;el('time-details').append(title);
    for(const text of [
      `Получение котировок: ${dateTime(leg.quote_received_ms)}. Подтверждение состояния фандинга: ${dateTime(leg.funding_received_ms)}.`,
      `Ставка явно присутствовала: ${dateTime(leg.funding_observed_ms)}. Наблюдаемое изменение ставки: ${dateTime(leg.funding_changed_ms)}.`,
      `Время сообщения котировок: ${dateTime(leg.quote_source_ms)}. ${leg.funding_response_ms==null?
        `Время сообщения фандинга: ${dateTime(leg.funding_source_ms)}.`:
        `Время HTTP-ответа о фандинге: ${dateTime(leg.funding_response_ms)}.`}`]){
      const line=document.createElement('p');line.textContent=text;el('time-details').append(line);
    }
  }
  const footer=document.createElement('p');footer.textContent='Времена показаны по Бишкеку. Новое сообщение с унаследованным полем не означает, что ставка изменилась. ';el('time-details').append(footer);
  refreshPins(true);
  renderSettings(data.settings,fillFees);
  el('card').setAttribute('aria-busy','false');
}
async function load(changes={},initial=false,fillFees=false){
  const ticket=++serial;pending++;
  const parameters={asset:model?.asset??'BTC',source:model?.source==='pinned'?'pinned':'live',direction:model?.direction??'binance_bybit',hours:model?.hours??1,mode:'combined',fees:appliedFees,...changes};
  el('error').hidden=true;
  el('card').setAttribute('aria-busy','true');
  document.querySelectorAll('button').forEach(button=>button.disabled=true);
  const controller=new AbortController();
  const timeout=setTimeout(()=>controller.abort(),7000);
  try{
    const response=await apiFetch('/api/card',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(parameters),signal:controller.signal});
    const data=await response.json();if(ticket!==serial)return false;
    if(!response.ok)throw new Error(data.error??'Не удалось пересчитать сценарий.');
    render(data,fillFees||initial);return true;
  }catch(error){
    if(ticket!==serial)return false;
    el('card').setAttribute('aria-busy','false');el('error').hidden=false;
    if(model&&!model.historical)invalidateLive('Нет связи с локальным сервером');
    el('error').textContent=model?`${error.message} Ниже остаётся предыдущий результат.`:'Не удалось загрузить карточку. Проверь локальный сервер и базу.';
    return false;
  }finally{
    pending--;clearTimeout(timeout);
    if(ticket===serial){
      el('card').setAttribute('aria-busy','false');
      document.querySelectorAll('button').forEach(button=>button.disabled=false);
      updatePinButtons();updateSettingsButtons();
    }
  }
}

function pinId(asset,direction){return `${asset}:${direction}`;}
function updatePinButtons(){
 for(const row of pinRows){const node=pinNodes.get(row.id);if(node)node.querySelector('.open-pinned').disabled=!row.detail_supported;}
 for(const button of document.querySelectorAll('[data-pin-id],#detail-pin')){
  const id=button.id==='detail-pin'&&model?pinId(model.asset,model.direction):button.dataset.pinId;
  const saved=pinIds.has(id);button.textContent=saved?'Снять закрепление':'Закрепить';
  button.setAttribute('aria-pressed',String(saved));button.disabled=pinBusy||!model||(!lastPinsResponse);
 }
}
function renderPins(data){
 pinRows=data.items;pinIds=new Set(pinRows.map(row=>row.id));lastPinsResponse=performance.now();
 const parent=el('pinned-list');
 for(const [index,row] of pinRows.entries()){
  let card=pinNodes.get(row.id);
  if(!card){
   card=document.createElement('article');card.className='opportunity-card';card.dataset.pin=row.id;
   card.append(textNode('h3','','opportunity-title'),textNode('p','','opportunity-status'),textNode('p','','benefit-badge'),textNode('div','','opportunity-legs'),textNode('p','','pin-spreads'));
   const score=textNode('div','','opportunity-score');score.append(textNode('span',''),textNode('strong',''));card.append(score,textNode('p','','opportunity-notice'));
   const details=textNode('button','Подробности','open-pinned');details.type='button';
   details.addEventListener('click',()=>openDetail(row.asset,row.direction,'pinned'));
   const remove=textNode('button','Снять закрепление','remove-pin');remove.type='button';remove.addEventListener('click',()=>mutatePin(row.asset,row.direction,false));
   card.append(details,remove);pinNodes.set(row.id,card);
  }
  card.querySelector('h3').textContent=`${row.asset} / USDT · бессрочный`;
  card.querySelector('.opportunity-status').textContent=row.data_status==='fresh'?'Свежие данные':'Последние значения · обновления недоступны';
  renderBenefit(card.querySelector('.benefit-badge'),row);
  const legs=card.querySelector('.opportunity-legs');legs.replaceChildren();
  for(const leg of row.legs)legs.append(compactLeg(leg));
  if(!row.legs.length)legs.append(textNode('p',`Лонг ${row.long_exchange} · шорт ${row.short_exchange}`));
  card.querySelector('.pin-spreads').textContent=`Спред входа ${row.percentages?.entry_spread??'—'}`;
  const score=card.querySelector('.opportunity-score');score.firstChild.textContent=row.mode_label?`${row.mode_label} · ${row.hours} ч`:'Сценарий';score.lastChild.textContent=row.score??'—';score.lastChild.classList.toggle('negative',!!row.score?.startsWith('−'));
  const notice=card.querySelector('.opportunity-notice');
  const flags=[!row.search_filter_pass?'Не проходит фильтр оборота':null,row.search_enabled===false?'Биржа выключена для поиска':null,!row.detail_supported?'Нет подробностей':null].filter(Boolean);
  notice.textContent=flags.join(' · ');notice.hidden=!flags.length;
  card.querySelector('.open-pinned').disabled=!row.detail_supported;card.querySelector('.remove-pin').disabled=pinBusy;
  if(parent.children[index]!==card)parent.insertBefore(card,parent.children[index]??null);
 }
 for(const [id,node] of pinNodes)if(!pinIds.has(id)){node.remove();pinNodes.delete(id);}
 el('pins-count').textContent=String(pinRows.length);
 el('pins-status').textContent=pinRows.length?'Обновление по доступным данным; результаты остаются сценариями.':'Пока нет закреплений. Нажми «Закрепить» на нужной связке.';
 updatePinButtons();
}
function invalidatePins(message){
 if(!pinRows.length)return;
 el('pins-status').textContent=message+'. Последние значения сохранены.';
 for(const card of el('pinned-list').children){card.querySelector('.opportunity-status').textContent='Обновления недоступны';card.querySelector('.opportunity-score strong').textContent='—';renderBenefit(card.querySelector('.benefit-badge'),null);}
}
async function refreshPins(force=false){
 if(!model||((pinRequests||pinBusy)&&!force))return;
 const ticket=++pinSerial;pinRequests++;
 const controller=new AbortController(),timeout=setTimeout(()=>controller.abort(),7000);
 try{
  const response=await apiFetch('/api/pins/view',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({hours:model.hours,mode:'combined',fees:model.fee_scope==='view'?model.fee_inputs:null}),signal:controller.signal});
  const data=await response.json();if(ticket!==pinSerial)return;
  if(!response.ok)throw new Error(data.error??'Не удалось прочитать закрепления');
  renderPins(data);el('pins-error').hidden=true;
 }catch(error){if(ticket===pinSerial){el('pins-error').hidden=false;el('pins-error').textContent=error.message;invalidatePins('Нет связи с закреплениями');}}
 finally{pinRequests--;clearTimeout(timeout);}
}
async function mutatePin(asset,direction,add){
 if(pinBusy)return;pinBusy=true;pinSerial++;updatePinButtons();
 for(const b of document.querySelectorAll('.remove-pin'))b.disabled=true;
 const controller=new AbortController(),timeout=setTimeout(()=>controller.abort(),7000);
 try{
  const response=await apiFetch('/api/pins',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({action:add?'add':'remove',asset,direction}),signal:controller.signal});
  const data=await response.json();if(!response.ok)throw new Error(data.error??'Не удалось изменить закрепление');
  if(!add&&model?.source==='pinned'&&pinId(model.asset,model.direction)===pinId(asset,direction))await load({source:'live'});
  await refreshPins(true);
 }catch(error){el('pins-error').hidden=false;el('pins-error').textContent='Изменение не подтверждено: '+error.message;}
 finally{pinBusy=false;clearTimeout(timeout);updatePinButtons();for(const b of document.querySelectorAll('.remove-pin'))b.disabled=false;}
}
el('detail-pin').addEventListener('click',()=>{if(model)mutatePin(model.asset,model.direction,!pinIds.has(pinId(model.asset,model.direction)));});
setInterval(()=>{
 if(lastPinsResponse&&performance.now()-lastPinsResponse>4000)invalidatePins('Нет подтверждения обновлений');
 if(!document.hidden)refreshPins();
},1000);
document.addEventListener('visibilitychange',()=>{if(!document.hidden){invalidatePins('Проверяем актуальность');refreshPins(true);}});
el('swap').addEventListener('click',()=>{if(model)load({source:'live',direction:model.direction.split('_').reverse().join('_')});});
for(const button of document.querySelectorAll('[data-hours]'))button.addEventListener('click',()=>{if(model)load({hours:Number(button.dataset.hours)});});

function updateSettingsButtons(){
 el('fee-form').querySelector('[type="submit"]').disabled=settingsBusy||!settingsRevision;
 el('reset').disabled=settingsBusy;
}
function renderSettings(settings,force=false){
 if(!settings)return;
 if(force||(!settingsDirty&&!settingsBusy)){
  settingsVenues=Object.keys(settings.exchanges);
  for(const entry of document.querySelectorAll('[data-exchange-setting]'))entry.hidden=!settingsVenues.includes(entry.dataset.exchangeSetting);
  for(const venue of settingsVenues){el(`exchange-${venue}`).checked=settings.exchanges[venue].enabled;el(`fee-${venue}`).value=settings.exchanges[venue].fee_percent;}
  settingsRevision=settings.revision;settingsDirty=false;el('settings-status').textContent='Настройки загружены.';
 }
 updateSettingsButtons();
}
for(const input of el('fee-form').querySelectorAll('input'))input.addEventListener('input',()=>{settingsDirty=true;el('settings-status').textContent='Есть несохранённые изменения.';});
el('fee-form').addEventListener('submit',async event=>{
 event.preventDefault();if(settingsBusy||!settingsRevision)return;
 settingsBusy=true;updateSettingsButtons();el('settings-error').hidden=true;
 const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),7000);
 try{
  const exchanges=Object.fromEntries(settingsVenues.map(venue=>[venue,{enabled:el(`exchange-${venue}`).checked,fee_percent:el(`fee-${venue}`).value}]));
  const response=await apiFetch('/api/settings',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({exchanges,expected_revision:settingsRevision}),signal:controller.signal});
  const data=await response.json();if(!response.ok)throw new Error(data.error??'Не удалось сохранить настройки');
  settingsDirty=false;renderSettings(data,true);appliedFees=null;pinSerial++;
  await load({fees:null},false,true);el('settings-status').textContent='Настройки сохранены.';
 }catch(error){el('settings-error').hidden=false;el('settings-error').textContent='Сохранение не подтверждено: '+error.message;}
 finally{clearTimeout(timer);settingsBusy=false;updateSettingsButtons();}
});
el('reset').addEventListener('click',async()=>{
 if(settingsBusy)return;settingsBusy=true;updateSettingsButtons();
 const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),7000);
 try{const response=await apiFetch('/api/settings',{cache:'no-store',signal:controller.signal});const data=await response.json();if(!response.ok)throw new Error(data.error);renderSettings(data,true);el('settings-error').hidden=true;appliedFees=null;await load({fees:null},false,true);}
 catch(error){el('settings-error').hidden=false;el('settings-error').textContent=error.message;}
 finally{clearTimeout(timer);settingsBusy=false;updateSettingsButtons();}
});

function invalidateLive(message){
  if(!model||model.historical)return;
  el('data-label').textContent=message;el('data-tag').textContent='Обновления недоступны';
  el('data-age').textContent=`${message}. Последняя успешная проверка: ${dateTime(model.as_of_ms)}.`;
  el('availability').textContent='Показаны последние значения. Текущий сценарий недоступен.';
  for(const id of ['score-value','price-result','funding-result','combined-result'])setValue(id,null);
  el('score-note').textContent='Нет подтверждения актуальности данных';
  renderBenefit(el('detail-benefit'),null);
  el('opportunity-list').replaceChildren();el('diagnostic-list').replaceChildren();
  el('diagnostic-section').hidden=true;el('search-details').hidden=true;el('list-excluded').textContent='';el('list-status').classList.add('feed-unavailable');el('list-status').textContent='Обновления недоступны. Свежих связок пока нет';
}
setInterval(()=>{
  if(model&&!model.historical){
    if(performance.now()-lastLiveResponse>4000)invalidateLive('Нет подтверждения обновлений');
    if(!pending&&!document.hidden)load();
  }
},1000);
document.addEventListener('visibilitychange',()=>{
  if(model&&!model.historical&&!document.hidden){invalidateLive('Проверяем актуальность');if(!pending)load();}
});
load({},true);
