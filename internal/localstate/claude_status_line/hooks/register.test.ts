import { expect, mock, test } from 'claude-code/testing'

const LINE = '♪ valentin · online · ✉ 2'

test('shows the command output, refreshes on a timer, and clears it on failure', async ($, on) => {
  const clock = mock.clock(on)
  const shown: (string | undefined)[] = []
  let isReachable = true
  on('session.start', (_, e) => ({ cwd: e.cwd }))
  on('ui.status', (_, e) => {
    shown.push(e.text)
    return { value: undefined }
  })
  on('process.run', (_, e) => {
    expect(e.argv.slice(1)).toEqual(['mcp', 'statusline', 'claude'])
    if (!isReachable) throw new Error('missing binary')
    return { value: { exitCode: 0, stdout: `${LINE}\n`, stderr: '', isStdoutTruncated: false, isStderrTruncated: false } }
  })

  await $.session.start({ cwd: '/', surface: 'terminal', isInteractive: true })
  await clock.advance(1)
  expect(shown.at(-1)).toBe(LINE)

  isReachable = false
  await clock.advance(15_000)
  expect(shown.at(-1)).toBe(undefined)
})
