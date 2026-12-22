import { login } from "./session.ts";
declare const chrome:{runtime:{
  id:string;
  onMessage:{addListener:(handler:(message:{action:string;scope:string},sender:{id:string},respond:(value:{ok:boolean})=>void)=>boolean)=>void};
}};
chrome.runtime.onMessage.addListener((message,sender,respond)=>{
  if(sender.id!==chrome.runtime.id || message.action!=="connect")return false;
  login(message.scope).then(()=>respond({ok:true}),()=>respond({ok:false}));
  return true;
});
