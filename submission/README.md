# Final submission: where each graded part is

CS6650 Final Project, Fall 2026 · Team: Siyue, Jingyu, Tian, Jian · Repository: https://github.com/chenbenny31/tide

| # | Graded part | Where it is |
| --- | --- | --- |
| 1 | **Code** (5 marks) | The repository itself. [`README.md`](../README.md) introduces the project and why we built it. The history is in the commits, pull requests #1–#12 and issue #10. Experiment code: [`scripts/run_matrix.sh`](../scripts/run_matrix.sh), [`analysis/`](../analysis/), [`deploy/aws/`](../deploy/aws/). |
| 2 | **Project management** (5 marks) | [`2-project-management.md`](2-project-management.md): how we broke the problem down, who built what, the timeline and the problems we hit. |
| 3 | **Experiments** (10 marks) | [`3-experiments-report.pdf`](3-experiments-report.pdf), 4 pages. Data: [`docs/results-aws-20261212/`](../docs/results-aws-20261212/) (the reported runs) and [`docs/results-local-20261212/`](../docs/results-local-20261212/) (a local cross-check). Report source and figure script: [`report-src/`](report-src/). |
| 4 | **Community engagement** (5 marks) | [`4-community-engagement.md`](4-community-engagement.md): the Piazza post and the link to it. |
| 5 | **Presentation slides** | [`5-presentation-slides.pdf`](5-presentation-slides.pdf), 10 slides. Speaker notes are in the live deck. |

The individual Lessons Learned reflections are submitted separately on Canvas.

## Rebuilding the report

From the repository root:

```sh
python3 submission/report-src/figs.py                 # fig1_e1.svg, fig2_e2.svg, fig3_e3.svg from the AWS runs
python3 submission/report-src/render.py "$PWD/submission/report-src/report.html" submission/3-experiments-report.pdf
```

`render.py` needs Python Playwright with Chromium; `figs.py` needs matplotlib.
