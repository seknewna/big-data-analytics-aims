# Assignments: overview and grading

You will complete **three** individual assignments and one group capstone project.

- **A1** and **A2** are for everyone.
- For the third, choose **one** of **A3 (Streaming)** or **A4 (Geospatial data for Rwanda)**, whichever interests you more.
- There is also an [optional machine learning exercise](optional-ml.md) to go with the optional Chapter 14. It is not graded.

Each assignment gets 3 or 4 working days, including a weekend where possible.

| # | Title | Chapters | Main data | Released | Due | Weight |
|---|---|---|---|---|---|---|
| [A1](a1-formats-engines.md) | File formats and fast tools | 1 to 4, 6 | New York taxi trips | Day 6 | Day 9 | 15% |
| [A2](a2-spark.md) | MapReduce and Spark | 5, 7, 8 | Wikipedia page views | Day 8 | Day 11 | 15% |
| [A3](a3-streaming.md) | Streaming | 9 | Live Wikipedia edits | Day 10 | Day 13 | 15% (choose A3 **or** A4) |
| [A4](a4-geospatial.md) | Geospatial data for Rwanda | 10 | CHIRPS rainfall, Open Buildings, WorldPop | Day 10 | Day 13 | |
| [Capstone](capstone.md) | Group project | All | Your choice | Day 3 | Day 15 | 45% |
| [Optional](optional-ml.md) | Machine learning at scale | 14 (optional) | Taxi trips or Amazon reviews | Any time | None | Not graded |

The remaining 10% of the course grade comes from the daily quizzes and lab participation.

Each assignment should take about **8 hours** of independent work. Tasks marked "going further" are optional and never needed for full marks.

## What to hand in

Every submission is a **GitHub repository** (private and shared with the instructor, or through GitHub Classroom), organised like this:

```text
README.md            # how to run your work, what each file does, your main findings
requirements.txt     # the packages you used, with versions (or environment.yml)
notebooks/           # your notebooks, run from top to bottom, with outputs visible
src/                 # reusable code: functions and jobs
report.pdf           # 3 to 6 pages: method, results, discussion (or report.md)
data/README.md       # how to download the data (do NOT include the data itself)
```

## How assignments are marked

| Criterion | Excellent (90 to 100%) | Good (70 to 89%) | Adequate (50 to 69%) | Not enough (below 50%) |
|---|---|---|---|---|
| **Correct results (35%)** | Every task is correct and checked in an independent way | Small mistakes | Some tasks wrong or not checked | Big mistakes or missing tasks |
| **Thinking about scale (25%)** | Choices backed by measurements (time, memory, query plans, Spark UI), with trade-offs discussed | Sensible choices, some measurements | It works, but choices are not explained | The approach would not work on bigger data, with no awareness of why |
| **Clean, re-runnable code (20%)** | Clear, organised and commented; runs from the README in one go | Mostly re-runnable | Hard to run; file paths only work on your computer | Cannot be run |
| **Communication (20%)** | Clear report, good figures, honest about limitations, useful conclusions | Clear but brief discussion | Results without interpretation | Unclear or missing report |

## Using AI assistants

You may use AI assistants for help with syntax, fixing errors and explanations. But:

1. say in your README what you used them for;
2. be ready to explain every line of your code if asked;
3. never hand in generated text as your own analysis without checking it.

Results that cannot be reproduced get zero for correctness.

## Power cuts, slow internet and deadlines

Power cuts and connection problems happen. If a download or a cloud job fails, write down what happened and hand in results on a smaller part of the data, clearly explained. Good reasoning on smaller data still earns marks. Contact the instructor or tutors **before** the deadline, not after.
