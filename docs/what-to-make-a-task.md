# What to Make a Task

- Make each test a task, so a failure names the test and points at its output.
- Make a task for work you run by name, such as `bun scripts/ci.ts lint`.
- Make a task for work several tasks use, such as a build. It runs once per run.
- Make a task for slow setup that needs its own `timeout`. A task's timeout leaves out time it spends waiting for tasks it uses.
- Use a function or Effect for work that takes input or runs more than once. A task takes no arguments and runs once per run.
- Keep anything live, such as a process or a connection, inside one task. A task passes on only what its `output` schema describes.
