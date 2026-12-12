import { createHash } from 'node:crypto'

// Both producers can see the successful close message, but only Kata knows
// the immutable issue UID. Project names, titles and evidence never leave here.
export function closeReceipt(session, ref, message) {
  if (!session || !/^[\w.-]+#[\w-]+$/.test(ref) || typeof message !== 'string' ||
      !message.includes(' (task: ') || !message.endsWith(`; ${ref})`)) return
  return createHash('sha256').update(JSON.stringify(['kata.close.v1', session, ref, message])).digest('hex')
}

export function completedTask({ input, details, isError }, session) {
  if (isError !== false || input?.op !== 'done' || details?.op !== 'done' ||
      typeof input.message !== 'string' || !input.message.trim() || !input.task ||
      !Array.isArray(details.kata?.phases)) return
  const matches = details.kata.phases.flatMap(p => Array.isArray(p?.tasks) ? p.tasks : [])
    .filter(t => t && (t.ref === input.task || t.content === input.task))
  if (matches.length !== 1) return
  const { status, ref, content } = matches[0]
  if (status !== 'completed' || !ref || !content) return
  const id = closeReceipt(session, ref, `${input.message.trim()} (task: ${content}; ${ref})`)
  if (id) return { ref, id }
}
