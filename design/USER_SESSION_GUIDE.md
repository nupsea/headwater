# User session guide (P4)

Status: Ready to use. No session has taken place yet.

Goal: learn if Headwater gives a real person a trusted answer from their own data, and if they
come back. This is a test of the product, not of the person.

## Who

Five people: three consultants or analysts, and two people who build data agents. They have not
seen Headwater before, and they have a real question about real data.

## Before

- Ask for one dataset (CSV, DuckDB, or a read-only database) and one question they must answer
  in their work. They must be allowed to use the data.
- Use their computer, or a clean one. Install Headwater and check that the judge works.
- If the judge is a cloud model, tell them that result statistics go to that provider. Offer
  the local model.
- Ask before you record. Write no client data, names, or screenshots of data into this repository.
- Copy `sessions/TEMPLATE.md` to `sessions/S1.md` (then `S2.md`, and so on).

## Rules

- Do not explain or defend the product. Ask "What do you expect here?" and wait.
- Do not help, unless the person is blocked for 5 minutes. Write down the time, and what you said.
- Write what they do and say, not what you think it means.

## The 60 minutes

| Minutes | What | Say |
|---|---|---|
| 0-5 | Start | "Think aloud. You cannot do anything wrong. I will not help much." |
| 5-10 | Today | "How do you answer this question now? How do you know the number is right?" |
| 10-40 | Task 1: a trusted answer | "Get an answer to your question that you would send to your client or manager." Start the timer. |
| 40-50 | Task 2: a doubtful answer | "Pick an answer that is not certified. What is wrong with it, and is Headwater right?" |
| 50-60 | Questions | See below. |

**Agent builders** do task 1 in Claude Code with the MCP server connected. For task 2, ask the
agent for a number over a join, and see what they do with the trust state.

Stop the timer when the person says that they trust an answer. If that does not happen, write
"none": this is a result too.

**Check each alert.** For each "do not trust" that they see, find out together if the problem is
real in the data. Count it as correct or false. Do not count one you could not check.

## Questions

1. What does "Certified" mean to you? (Ask before you explain it.)
2. Was there a moment when you did not believe Headwater? When?
3. What would you have missed without it?
4. Which part would you keep, if you could keep only one?
5. Would you use this next week? Yes or no. For what?

## After

- Fill in the notes on the same day, and add the row in `sessions/SUMMARY.md`.
- Leave Headwater installed. Do not send reminders.
- After 7 days, ask one question: "Did you open Headwater again since we met?" If yes, ask what for.
