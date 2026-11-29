import { Context } from '@deepseek-ai/cordis'
import SessionStore, { SessionId } from '@deepseek-ai/dsh-session'
import type { Session, SessionEvent } from '@deepseek-ai/dsh-session'
import { createToolResultMessage, createMessage, freezeMessage, MessageId, ToolCallId } from '@deepseek-ai/dsh-llm'
import * as Jsonl from '@deepseek-ai/dsh-session-persistence-jsonl'
import { appendFile, mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { describe, expect, it, onTestFinished, vi } from 'vitest'
import { readPersisted, verifyAfterOwnerFlush, type JournalExpectation } from './interaction-journal-receipt.fixture.ts'

const callId = ToolCallId('fixture-call-1')
const approvalId = 'fixture-approval-1' as SessionEvent<'approval/asked'>['data']['id']
const answer = {answers:[{id:'scope',selected:['yes']}]}
const answerJson = JSON.stringify(answer)
const unknown = {status:'unknown'}
const requestId = '00000000-0000-4000-8000-000000000001'
const reservationDigest = 'b'.repeat(64)
function binding(session: Session, native: JournalExpectation['native']): JournalExpectation {
  return {sessionId:session.id,cursor:Number(session.seq),requestId,reservationDigest,native}
}
async function setup() {
  const root = await mkdtemp(join(tmpdir(),'dsh-receipt-journal-'))
  const contexts: Context[] = []
  onTestFinished(async()=>{
    for(const ctx of contexts.reverse()) await ctx.fiber.dispose()
    await rm(root,{recursive:true,force:true})
  })
  const mount = async()=>{
    const ctx = new Context()
    contexts.push(ctx)
    await ctx.plugin(SessionStore)
    await ctx.plugin(Jsonl,{root,compression:'none'})
    return ctx
  }
  const ctx = await mount()
  const session = ctx.sessions.create(SessionId('receipt-fixture'))
  return {ctx,session,mount,root}
}
function start(session: Session, turn=1) {
  session.append('turn/start',{turn})
}
function end(session: Session, turn=1, reason: 'completed'|'interrupted'='completed') {
  session.append('turn/end',{turn,reason:{kind:reason}})
}
function asked(session: Session) {
  start(session)
  session.append('approval/asked',{id:approvalId,toolName:'echo',callId})
  return binding(session,{kind:'approval',id:approvalId,callId,outcome:'allowed-once'})
}
function decided(session: Session,outcome: 'allowed-once'|'rejected'|'cancelled'='allowed-once') {
  session.append('approval/decided',{id:approvalId,outcome})
}
function call(session: Session) {
  start(session)
  session.append('step/start',{turn:1,step:1})
  const args = JSON.stringify({questions:[{id:'scope',question:'Proceed?',options:[{label:'yes'}]}]})
  session.append('assistant/message',{turn:1,step:1,stream:[],
    message:createMessage({role:'assistant',source:{kind:'model',provider:'mock',model:'mock'},
      content:[{type:'tool-call',id:callId,name:'ask_user_question',arguments:args}]}),
  },{surfaceOp:'append'})
  session.append('tool/call',{turn:1,step:1,callId,name:'ask_user_question',arguments:args})
}
function result(session:Session,payload:unknown,isError=false) {
  session.append('tool/result',{turn:1,step:1,message:createToolResultMessage({callId,content:[{type:'text',text:JSON.stringify(payload)}],isError})},{surfaceOp:'append'})
  session.append('step/end',{turn:1,step:1})
}
const exactMessageId=MessageId('fixture-continued-message')
function continued(session:Session) {
  call(session);result(session,{pending:true,callId});end(session)
  start(session,2)
  return binding(session,{kind:'continued-question',callId,messageId:exactMessageId,answerJson})
}
function reply(session:Session,id=exactMessageId,body=answer) {
  const message=freezeMessage({id,role:'user',source:{kind:'user-question-reply',callId,outcome:'answered'},content:[{type:'text',text:JSON.stringify({kind:'answer_to_pending_question',tool:'ask_user_question',callId,questions:[{id:'scope',question:'Proceed?'}],answers:body.answers})}]})
  session.append('agent/inbox/spliced',{target:'next-step',start:0,inserted:[message]})
  session.append('user/message',message,{surfaceOp:'append'})
}

describe('exact native interaction journal receipts over real JSONL',()=>{
  it('requires a closed persisted approval and independently reopens the exact receipt',async()=>{
    const {ctx,session,mount}=await setup()
    const writer=await ctx.sessionPersistence.create(session.header)
    const expected=asked(session)
    decided(session)
    expect(await verifyAfterOwnerFlush(ctx,session,writer,expected,()=>true)).toEqual(unknown)
    end(session)
    const receipt=await verifyAfterOwnerFlush(ctx,session,writer,expected,()=>true)
    expect(receipt).toMatchObject({status:'durable-match',requestId,reservationDigest,eventSeq:2,terminalSeq:3})
    await writer.close()
    const cold=await mount()
    expect(await readPersisted(cold.sessionPersistence,session.id,expected)).toEqual(receipt)
  })
  it.each(['cancelled','rejected'] as const)('refuses mismatched actual approval outcome %s',async outcome=>{
    const {ctx,session}=await setup()
    const writer=await ctx.sessionPersistence.create(session.header)
    const expected=asked(session);decided(session,outcome);end(session)
    expect(await verifyAfterOwnerFlush(ctx,session,writer,expected,()=>true)).toEqual(unknown)
    await writer.close()
  })
  it('refuses a listener-only flush without the actual write handle',async()=>{
    const {ctx,session}=await setup()
    const expected=asked(session);decided(session);end(session)
    expect(await ctx.sessions.flush(session)).toBe(true)
    expect(await ctx.sessionPersistence.stat(session.id)).toBeUndefined()
    expect(await verifyAfterOwnerFlush(ctx,session,undefined,expected,()=>true)).toEqual(unknown)
  })
  it('refuses a writer from another session and never acquires one',async()=>{
    const {ctx,session}=await setup()
    const other=ctx.sessions.create(SessionId('other-receipt-fixture'))
    const writer=await ctx.sessionPersistence.create(other.header)
    const expected=asked(session);decided(session);end(session)
    expect(await verifyAfterOwnerFlush(ctx,session,writer,expected,()=>true)).toEqual(unknown)
    expect(await ctx.sessionPersistence.stat(session.id)).toBeUndefined()
    await writer.close()
  })
  it('never upgrades an open or interrupted approval tail',async()=>{
    const {ctx,session,mount}=await setup()
    const writer=await ctx.sessionPersistence.create(session.header)
    const expected=asked(session);decided(session);end(session,1,'interrupted')
    expect(await verifyAfterOwnerFlush(ctx,session,writer,expected,()=>true)).toEqual(unknown)
    await writer.close()
    const cold=await mount()
    expect(await readPersisted(cold.sessionPersistence,session.id,expected)).toEqual(unknown)
  })
  it('ignores an incomplete physical crash tail in a new backend',async()=>{
    const {ctx,session,mount}=await setup()
    const writer=await ctx.sessionPersistence.create(session.header)
    const expected=asked(session);decided(session)
    await ctx.sessions.flush(session)
    await writer.close()
    const snap=await ctx.sessionPersistence.stat(session.id)
    if(snap?.location?.kind!=='jsonl') throw Error('fixture missing exact file')
    await appendFile(snap.location.path,'{"type":"turn/end","seq":3,"data":{"turn":1')
    const cold=await mount()
    expect(await readPersisted(cold.sessionPersistence,session.id,expected)).toEqual(unknown)
  })
  it('leaves failed owner flush unknown',async()=>{
    const {ctx,session}=await setup()
    const writer=await ctx.sessionPersistence.create(session.header)
    const expected=asked(session);decided(session);end(session)
    const failed=vi.spyOn(writer,'flush').mockRejectedValueOnce(Error('fixture disk failure'))
    expect(await verifyAfterOwnerFlush(ctx,session,writer,expected,()=>true)).toEqual(unknown)
    failed.mockRestore()
    await writer.close()
  })
  it('leaves revoked authority unknown even after storage completes',async()=>{
    const {ctx,session}=await setup()
    const writer=await ctx.sessionPersistence.create(session.header)
    const expected=asked(session);decided(session);end(session)
    let live=true
    ctx.on('session/flush',()=>{live=false})
    expect(await verifyAfterOwnerFlush(ctx,session,writer,expected,()=>live)).toEqual(unknown)
    await writer.close()
  })
  it.each(['exact','pending','changed','error'] as const)('matches only an exact completed blocking tool result: %s',async which=>{
    const {ctx,session}=await setup()
    const writer=await ctx.sessionPersistence.create(session.header)
    call(session)
    const expected=binding(session,{kind:'blocking-question',callId,answerJson})
    result(session,which==='pending'?{pending:true,callId}:which==='changed'?{answers:[{id:'scope',selected:['no']}]}:answer,which==='error')
    end(session)
    const receipt=await verifyAfterOwnerFlush(ctx,session,writer,expected,()=>true)
    expect(receipt.status).toBe(which==='exact'?'durable-match':'unknown')
    await writer.close()
  })
  it.each(['exact','other-message','changed','missing','open'] as const)('requires the attributed continued message and completed turn: %s',async which=>{
    const {ctx,session}=await setup()
    const writer=await ctx.sessionPersistence.create(session.header)
    const expected=continued(session)
    if(which!=='missing')reply(session,which==='other-message'?MessageId('other-message'):exactMessageId,which==='changed'?{answers:[{id:'scope',selected:['no']}]}:answer)
    if(which!=='open')end(session,2)
    const receipt=await verifyAfterOwnerFlush(ctx,session,writer,expected,()=>true)
    expect(receipt.status).toBe(which==='exact'?'durable-match':'unknown')
    await writer.close()
  })
})
