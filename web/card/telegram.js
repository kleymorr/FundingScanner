'use strict';
// Credentials stay only in this closure. Never persist initData/session in storage.
window.FundingAuth=(()=>{
 let session=null,blocked=false,loginPromise=null;
 function lock(message){
  blocked=true;session=null;
  document.documentElement.classList.add('telegram-locked');
  const status=document.getElementById('telegram-access');status.hidden=false;status.textContent=message;
 }
 async function login(){
  const app=window.Telegram?.WebApp;
  if(!app?.initData){lock('Откройте приложение через @FunUnlockBot в Telegram.');throw new Error('Нужен вход через Telegram');}
  const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),7000);
  try{
   app.ready();app.expand();
   const response=await fetch('/api/auth',{method:'POST',credentials:'omit',headers:{'Content-Type':'application/json'},body:JSON.stringify({init_data:app.initData}),signal:controller.signal});
   const data=await response.json();
   if(!response.ok||typeof data.session!=='string')throw new Error('Вход не подтверждён');
   session=data.session;document.documentElement.classList.remove('telegram-locked');document.getElementById('telegram-access').hidden=true;
  }catch(error){lock('Не удалось подтвердить вход. Закройте и заново откройте Mini App.');throw new Error('Вход не подтверждён');}
  finally{clearTimeout(timer);}
 }
 return {async fetch(path,options={}){
  if(blocked)throw new Error('Заново откройте Mini App через Telegram');
  if(typeof path!=='string'||!path.startsWith('/api/')||path.startsWith('//'))throw new Error('Недопустимый адрес API');
  if(!loginPromise)loginPromise=login();
  await loginPromise;
  if(blocked)throw new Error('Сеанс завершён');
  const headers=new Headers(options.headers??{});headers.set('X-Funding-Session',session);
  const response=await fetch(path,{...options,headers,credentials:'omit',redirect:'error'});
  if(response.status===401){lock('Сеанс завершён. Закройте и заново откройте Mini App.');throw new Error('Сеанс завершён');}
  return response;
 }};
})();
