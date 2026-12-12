// Classify the first direct response to a run (or a live steering input).
// Full, unqualified verdicts are deliberately much narrower than observations.
const verdict = /^(?:这次|这项任务|这个结果|本次交付|我确认)?\s*(验收通过了?|通过验收了?|验收未通过|验收不通过|没通过验收|未通过验收|验收失败|accepted|rejected)[。.!！]*$/i
const signals = [
  ['correction', /^(?:不对(?:呀|啊)?|错了|你(?:又)?(?:搞错了|理解错了|弄反了|改错了)|不是这个意思|我说的是|我指的是|这不是我要的|还是没解决|that(?:'s| is) wrong|you misunderstood)/i],
  ['rework', /^(?:请|麻烦你|帮我)?(?:重新(?:做|改|写|来)|重来|重做|重写|再改一遍|再做一遍|重试一下|try again|redo(?: this| it)?\b)/i],
  ['abandonment', /^(?:算了|先别做了|停下吧|别继续了|放弃吧|不做了|不用做了|到此为止|never mind|stop here|cancel this)(?:[，,。！!.\s]|$)/i],
  ['approval', /^(?:这次|这样|现在)?(?:很好|不错|挺好的|做得好|对了|可以了|没问题了|搞定了|符合预期|looks good|great job|that works)[。.!！]*$/i],
]

export function classify(text, receipts) {
  if (typeof text !== 'string' || text.length > 512) return
  const line = text.trim()
  if (!line || /[\r\n?？`<>]/.test(line)) return
  const target = /^([\w.-]+#[\w-]+)[\s:：,，]+(.+)$/.exec(line)
  const match = verdict.exec(target ? target[2] : line)
  if (match) {
    const rating = /^(?:验收通过|通过验收|accepted)/i.test(match[1]) ? 'pass' : 'fail'
    const data = { rating, rule: 'verdict.v1' }
    if (target) {
      const id = receipts.get(target[1])
      if (!id) return
      data.receipt_id = id
    }
    return { name: 'feedback.recorded', data }
  }
  for (const [kind, pattern] of signals) {
    if (pattern.test(line)) return { name: 'feedback.observed', data: { kind, rule: `${kind}.v1` } }
  }
}
