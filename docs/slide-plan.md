# VietPulse · Presentation Plan

Slide-by-slide plan for the milestone presentation. The deck follows
`BaoCao-VietPulse-v2.md` section by section: every slide below names the report
subsection it presents, and every number and table on a slide is taken from that
subsection unchanged.

**Nothing in this plan requires rerunning the pipeline.** All figures either already
existed or were drawn from numbers already recorded in the report and in the evidence
directory. The one data file read while drawing them was the stored latency measurement.

**Conventions**

- Every slide carries at most three visuals. Most carry one or two.
- **Slide copy has a fixed shape.** Each point on a slide opens with a short bold lead-in
  naming the sub-topic it presents, and a slide carries at most 3 of them. The copy below
  is written that way, so the bold lines can be set as the slide's own sub-headings.
- **Bullets, not paragraphs.** Under each lead-in, one fact per bullet, one line each
  where possible. Prose belongs in the speaker's mouth, not on the screen.
- **Write numbers as numerals.** 3 days, 2 sites, 16.7%, 47,911 — never "three" or
  "16.7 percent". Bold the number the audience is meant to carry away, and give units
  the short way (h, %, GB).
- **Say where each figure goes.** Every slide with a visual carries a **Layout** note
  naming the column or band each block sits in. The default is text above, figure below:
  a figure is evidence for a claim, so it comes **after** the bullets it proves. Put a
  figure before the text only when the figure *is* the point and the text annotates it,
  as on Slide 10.
- **A conclusion only where it is reused.** End a slide with a **→** line when that
  takeaway is picked up later in the deck — a decision a later slide depends on, a
  number a later slide scores against, a limit Slide 30 or 31 returns to — and name the
  slide it feeds. A slide that only reports what it shows ends with its last bullet.
  Overusing the device is what makes the audience stop reading it.
- Figures and tables are numbered continuously across the deck, so the speaker can refer
  to them aloud.
- Each visual is marked **Ready** (the image file exists) or **From report** (a table the
  slide author copies from the named report section).
- Slide copy avoids implementation identifiers, as the report body does. Code names live
  in Appendix C and belong on backup slides only.

**Deck size.** 31 content slides, plus a title slide and a closing slide. At roughly 40
seconds a slide this is a 22-minute talk. Cut lists for 20 and 15 minutes are at the end.

**Template note.** The built Slide 1 shows a sidebar with three entries for Section 1.
The report has four subsections, so that sidebar needs a fourth entry, *1.4 Scope and
limitations*.

---

# Title slide

**Title**

> VietPulse: Tracking Sentiment and Topics in Vietnamese News and Public Opinion

**Subtitle**

> Milestone project · IT4043E Big Data Storage and Processing
> Hanoi University of Science and Technology · Lecturer: Trần Việt Trung

**Footer**

> The five team members and their areas, as listed on the first page of the report.

No visuals.

---

# 1. Problem Definition

## Slide 1 · 1.1 Background and Problem Statement
*Report §1.1*

**Copy**

> **1 · 2 streams, 2 different pictures**
>
> - A news article tells us what the press writes.
> - The comments below it tell us how readers react.
> - Both are spread over many sites, and both grow every day.
>
> **2 · VietPulse answers 3 questions**
>
> - Which topics are discussed most in the last few hours, and with what sentiment?
> - On which topics does the tone of the articles differ from the reaction of readers?
> - How does sentiment change over several months?
>
> **→** Question 1 needs an answer in minutes; questions 2 and 3 need recomputation over
> the full history. 2 kinds of need — and that is where the 2 branches on Slide 9 come
> from.

**Layout**

Figure 1 fills the right half, full height; blocks 1 and 2 stack in the left half; the
conclusion runs along the bottom under both. The screenshot is the hook, so crop it to
the headline and the first 3 comments and let it be readable from the back row.

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Figure 1 | Screenshot, two panels | A VnExpress article with a neutral headline, and its comment section with negative replies. | **Ready** |

*Caption.* Figure 1. A VnExpress article and its comment section: a neutral headline, but
mostly negative reader replies.

> **Change to the built slide.** The slide currently carries the problem statement and
> Figure 1. Add the three questions and the closing line that ties them to the two
> branches. That line is what the rest of the deck answers.

---

## Slide 2 · 1.2 Big Data Characteristics
*Report §1.2*

**Copy**

> **1 · 4 counts, each resting on a measurement**
>
> - Velocity, variety, volume, veracity — the measured value for each is in Table 1.
> - Not one of the 4 is an assumption.
>
> **2 · Volume alone is not the hard part**
>
> - **250,530** documents would fit on a single machine.
> - Data arrives continuously, and arrives late.
> - Every result must be recomputable when the model changes.
> - The system must stay correct while individual machines fail.

**Layout**

Block 1 is one line across the top. Table 1 sits directly under it, full width, 4 rows,
with the number bold in each row. Block 2 runs below the table as 4 short bullets — it is
the slide's point, so it comes after the evidence, not before it.

*No conclusion line — Slide 9 maps every characteristic to a design choice, and that is
where the takeaway belongs.*

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Table 1 | Four rows | Velocity, variety, volume and veracity, with the measurement for each: about 1,100 documents a day; long articles against short informal comments; 304,906 raw records and a 105-minute first scoring pass; 15.7% duplicates. | **From report** §1.2 |

*Caption.* Table 1. Big data characteristics of the problem.

---

## Slide 3 · 1.3 Technical Requirements
*Report §1.3*

**Copy**

> **1 · 5 functional requirements, from the 3 questions**
>
> - Sentiment timeline.
> - Full-text search with sentiment labels.
> - Daily topics and entities.
> - Press–public gap per topic.
> - Unsupervised topic discovery with an entity graph.
>
> **2 · What the course requires**
>
> - Lambda or Kappa, Spark, HDFS, Kafka, a NoSQL store, Kubernetes.
> - All **6** groups of Spark techniques.
>
> **3 · 8 non-functional metrics, fixed before any code**
>
> - Each one has a target; §6.2 reports the measured value against it.
>
> **→** The targets were agreed before implementation, so Slide 30 scores the system
> against its own promise rather than against a number chosen afterwards.

**Layout**

Blocks 1 and 2 as 2 columns across the top half, same number of lines each. Table 2 fills
the lower half, all 8 rows, at 14 pt or larger. Block 3 is the single line that bridges
them, set immediately above the table it describes.

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Table 2 | Eight rows | R1 to R8: requirement, metric and target. | **From report** §1.3 |

*Caption.* Table 2. Non-functional requirements and their targets.

> Table 2 is the one thing the audience must remember from Section 1, because Slide 30
> scores against it.

---

## Slide 4 · 1.4 Scope and Limitations
*Report §1.4*

**Copy**

> **1 · In scope**
>
> - Articles and comments, including historical data.
> - All **3** processing layers.
> - The dashboards.
> - Deployment with monitoring.
>
> **2 · Out of scope**
>
> - Training a language model from scratch.
> - An end-user application with accounts.
> - Paid cloud hosting.
>
> **3 · 4 things changed during the project**
>
> - Each change has a stated reason — Table 3.
> - The forum source is missing, so **"public opinion" here means comments under news
>   articles only**.

**Layout**

Blocks 1 and 2 side by side across the top, same number of lines each, with "out of
scope" in muted type. Table 3 full width below them. The last bullet of block 3 is the one
to leave on screen longest: set it apart, because it limits how every result in Section 5
should be read.

*No conclusion line — the honesty is the point, and Slide 30 is where it pays off.*

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Table 3 | Four rows | Change and reason: VOZ paused from 12 December; YouTube comments dropped; only two sites expose a readable comment API; PageRank written in-house instead of GraphFrames. | **From report** §1.4 |

*Caption.* Table 3. Changes of scope during the project.

> Saying this early, rather than at the end, is what makes Slide 30 read as an assessment
> rather than an excuse.

---

# 2. Data and Pipeline Solution

## Slide 5 · 2.1 Data Sources
*Report §2.1*

**Copy**

> **1 · Choosing the sources**
>
> - October: **14** news sites and the VOZ forum were test-crawled.
> - **12** returned articles.
> - Only **2** — VnExpress and Tuoi Tre — expose a comment API the crawler can read.
>
> **2 · How the data is collected**
>
> - The collector runs every **15 min**.
> - Each round re-scans comments on articles published in the last **72 h**.
> - History back to **1 May 2026** came from daily sitemaps, in a separate one-off pass.
>
> **3 · What that adds up to**
>
> - **250,530** documents · **232** days · **216 MB** as compressed Parquet.

**Layout**

Blocks 1 and 2 as 2 columns across the top. Table 4 under block 1 on the left; Figure 2
under block 2 on the right, because it quantifies what the bullets have just claimed.
Block 3 is a single bold line along the bottom, full width.

*No conclusion line — the slide reports what was collected; the design consequences start
on Slide 7.*

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Table 4 | Four rows | Source, access method, content and frequency, for articles, comments, historical data and the forum. | **From report** §2.1 |
| Figure 2 | Grouped bar chart | Documents after cleaning, by site and record type: 12,193 and 97,274 for VnExpress, 35,480 and 105,583 for Tuoi Tre. | **Ready** |

*Captions.* Table 4. Data sources and how they are read. Figure 2. Dataset size by site
and record type.

> **Asset.** `docs/figures/fig-dataset.png`.

---

## Slide 6 · 2.1 Record Samples
*Report §2.1*

**Copy**

> **1 · A single envelope for every record**
>
> - Source type · record identifier · event time · ingestion time · structure version ·
>   source-specific body.
> - The same **6** fields whatever the source.
>
> **2 · The sample that explains the speed layer**
>
> - A Tuoi Tre comment: written at **15:41**, visible only at **16:26**.
> - **45 min** late, because the site moderates comments before publishing them.
> - Event time and ingestion time are 2 separate fields because they are genuinely 2
>   different moments.

**Layout**

The 2 samples side by side: Table 5, the article, left; Table 6, the comment, right. Block
1 is one line above both. Block 2 sits under Table 6 and points at it — highlight the 2
timestamps inside the table rather than repeating them in the bullets. Keep the Vietnamese
text with its English gloss, as the report does; Sample 3, the forum post, goes to backup
B3.

*No conclusion line — the 45-minute delay is evidence for Slide 7, which draws the
conclusion from it.*

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Table 5 | Attribute and value | Sample 1, a VnExpress article: identifier, published and collected times, category, title, summary. | **From report** §2.1 |
| Table 6 | Attribute and value | Sample 2, a Tuoi Tre comment: identifier, parent article, written time, shown-after-moderation time, text, hashed author, likes. | **From report** §2.1 |

*Captions.* Table 5. A sample article record. Table 6. A sample comment record.

> **Assets.** Tables 5 and 6 are copied from §2.1; Sample 3 goes to backup B3.

---

## Slide 7 · 2.2 Data Characteristics: Lateness and Duplication
*Report §2.2, challenges C1 to C4*

**Copy**

> **1 · Comments arrive late — in 2 different ways**
>
> - They keep appearing **3 to 6 days** after the article is published.
> - Tuoi Tre holds every comment for editorial approval before showing it.
> - Measured on 24 Oct, over 490 Tuoi Tre comments:
>   **16.7%** arrived more than **2 h** late · **2.2%** more than **6 h** late.
>
> **2 · And many of them arrive more than once**
>
> - Comments are re-scanned every round, so the same comment is sent again and again.
> - Every collector failure resends a whole round.
> - **15.7%** of raw records are duplicates — **47,911** out of **304,906**.
> - The 2 sites number their records differently, so identifiers can collide.
>
> **→** Both were measured before the design was fixed, so each could be answered with a
> chosen number: a **6-hour watermark** (Slide 14) and **1 deduplication key** (Slide 11).

**Layout**

Two columns, text above its own evidence.

| | Left column | Right column |
| --- | --- | --- |
| Top | Block 1, lateness | Block 2, duplication |
| Below it | Figure 3 | Figure 4 |

The conclusion runs full width along the bottom. Each figure sits **after** the bullets it
proves, never before: the audience reads the claim, then sees the measurement that backs
it. Both figures are the same height, so the two columns end on the same line.

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Figure 3 | Bar chart | Share of comments missing from real-time counts at a 2-hour and a 6-hour waiting period, with the value later observed in production. | **Ready** |
| Figure 4 | Horizontal waterfall | 304,906 raw records, less 47,911 duplicates, 6,444 replayed test records and 21 malformed records, giving 250,530 clean documents. | **Ready** |

*Captions.* Figure 3. Share of comments missing from real-time counts at each watermark:
predicted in October, observed in December.
Figure 4. From raw records to clean documents.

> **Assets.** `docs/figures/fig-watermark.png` and `docs/figures/fig-cleaning-funnel.png`.
> Figure 3 shows the October prediction and the December outcome together, so the speaker
> can say the estimate held without returning to it in Section 5.

---

## Slide 8 · 2.2 Data Characteristics: Text, Cost and Correctness
*Report §2.2, challenges C5 to C10*

**Copy**

> **1 · The text is difficult, and scoring it is expensive**
>
> - Article bodies run far past the model's **256-token** limit.
> - Comments average about **110** characters.
> - Vietnamese is not word-segmented.
> - Scoring runs at about **24** documents/second on **1** thread.
>
> **2 · Reality, politeness, privacy, change**
>
> - **21** malformed records in the real data.
> - Polite crawling at **3–5 s** a request caps throughput.
> - Comments carry author names, so only a hash is stored.
> - The model and the dictionaries will change, so every result must be recomputable.

**Layout**

Blocks 1 and 2 as 2 columns of 4 bullets across the top half. Table 7 fills the lower
half, 6 rows of characteristic → consequence. Walk only 2 rows aloud; the rest are there
to be read.

*No conclusion line — Slide 9 is the conclusion for C1 to C10 together.*

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Table 7 | Six rows | C5 to C10: the characteristic, and the consequence it forces on the design. | **From report** §2.2 |

*Caption.* Table 7. Remaining data characteristics and their consequences.

---

## Slide 9 · 2.3 Pipeline Solution
*Report §2.3*

**Copy**

> **1 · 10 characteristics → 10 design choices**
>
> - Each characteristic forces exactly **1** choice.
> - The choices together are the architecture.
>
> **2 · Why Lambda, not Kappa**
>
> - Comments arrive days late — a single stream would hold state for days.
> - Topic discovery and PageRank need many days of data at once.
> - When the model changes only the batch reruns; no need to replay a log kept for
>   **7 days**.
>
> **→** The architecture is not a template picked in advance: it is what the 10 measured
> characteristics add up to. Slide 10 is the picture of it.

**Layout**

Block 1 is one line at the top. Table 8 fills the left two-thirds, 10 rows at 14 pt or
larger. Block 2 is a narrow band to the right of the table, so the Kappa comparison stands
beside the mapping rather than after it. The conclusion runs full width along the bottom.
Walk only 3 rows aloud: late data, duplicates, recomputability.

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Table 8 | Ten rows | Challenge, design choice, and the layer that implements it. | **From report** §2.3 |

*Caption.* Table 8. From data characteristic to design choice.

> **Asset.** Table 8 is copied from §2.3. Ten rows is dense: it is built to be read, not
> recited.

---

# 3. Pipeline Methodology

## Slide 10 · 3.1 Architecture Overview
*Report §3.1*

**Copy**

> **1 · A single entry point, 2 branches**
>
> - Kafka is the single entry point; from there the data follows 2 paths.
>
> **2 · Fast but provisional / slow but official**
>
> - Speed layer: numbers in **1–2 min**, but it scores only article summaries and ignores
>   records more than **6 h** late.
> - Batch layer: re-reads the whole master dataset, scores full article bodies, produces
>   the official numbers.
>
> **3 · Nothing is thrown away**
>
> - A second streaming job writes every record to storage unchanged.
> - The batch always has the full original data, including what the speed layer skipped.
>
> **→** Speed and completeness are separated rather than traded off. Slide 17 shows how
> the interface puts them back together.

**Layout**

**Figure 5 comes before the text here — the one exception to the default.** The diagram
takes the whole slide and the 3 blocks become short callouts placed on it: block 1 at the
Kafka node, block 2 on the orange and green branches, block 3 on the archive arrow. Every
later slide zooms into one region of this figure, so it has to be readable whole. The
conclusion sits in the empty corner. The component-and-version table is backup B1.

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Figure 5 | Architecture diagram | The full pipeline: sources, collector, Kafka, both branches, both serving stores, the interface layer. | **Ready** |

*Caption.* Figure 5. The VietPulse Lambda architecture. The orange branch is the speed
layer; the green branch is the batch layer.

> **Asset.** `docs/figures/fig-architecture.png`.

---

## Slide 11 · 3.2 Data Contracts
*Report §3.2*

**Copy**

> **1 · Interfaces agreed before any code**
>
> - The components were written in parallel, by different people.
> - Every interface has a fixed structure, a key and an owner.
> - Changing one requires agreement from both sides.
>
> **2 · A single key, used 3 times**
>
> - The document key = source type + record identifier.
> - It is the message key, the deduplication key, and the search document identifier.
> - Sending a record any number of times therefore yields exactly **1** document.

**Layout**

Table 9, the 6 envelope fields, left; Table 10, the 4 storage zones, right. Block 1 is one
line above both tables. Block 2 is a 3-line band under them, set apart, because its last
bullet is the only thing from this slide the audience has to carry. Say the time
convention aloud: everything is stored in UTC, but a document's "day" is its day in
Vietnam time, because that is how users read the dashboard.

*No conclusion line — Slide 21 is where the "exactly 1 document" claim gets measured.*

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Table 9 | Six rows | The six parts of the common envelope and what each means. | **From report** §3.2 |
| Table 10 | Four rows | The four storage zones: content, which component writes it, and its properties. | **From report** §3.2 |

*Captions.* Table 9. The common record envelope. Table 10. The four storage zones.

> **Assets.** Tables 9 and 10 are copied from §3.2.

---

## Slide 12 · 3.3 Ingestion Layer
*Report §3.3*

**Copy**

> **1 · Never lose a record; tolerate sending it twice**
>
> - A record is marked sent only after Kafka confirms every replica has it.
> - If Kafka fails mid-round the next round resends, and duplicates are removed later.
>
> **2 · What each round reads**
>
> - The feeds, for new articles.
> - Then the comments of at most the **80** newest articles per site.
> - Newest first — scanning oldest first once made every new comment arrive late.
>
> **3 · Surviving the loss of a broker**
>
> - **3** brokers · **3** replicas per partition · **2** must be in sync to accept a write.
> - Losing **1** broker does not stop ingestion.

**Layout**

Blocks 1, 2 and 3 as 3 equal columns across the top. Table 11 full width below them: the
**5** topics with their retention — **7 days** for new data, **2 days** for historical,
**14 days** for broken records. The crawling rules are spoken, not shown: robots.txt is
read, requests are spaced 3–5 s apart, each site is crawled from 1 machine, and the
browser identity is never changed to get around a block.

*No conclusion line — the payoff of these choices is the real outage on Slide 24.*

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Table 11 | Five or six rows | The Kafka topics: three for new data, one for historical data, one for broken records, with the retention of each, namely 7 days, 2 days and 14 days. | **From report** §3.3 and Appendix C |

*Caption.* Table 11. Kafka topics and their retention.

> **Asset.** Table 11 is copied from §3.3 and Appendix C.

---

## Slide 13 · 3.4 Speed Layer
*Report §3.4*

**Copy**

> **1 · 2 streaming jobs on the same topics**
>
> - Archive job: writes every record unchanged, every **10 min**.
> - Sentiment job: the real-time numbers, in **30-second** micro-batches.
>
> **2 · 3 queries, 3 checkpoints**
>
> - The sentiment job runs **3** queries in parallel, each with its own checkpoint.
> - Each one recovers on its own.
> - Broken records leave the first query with a reason attached, and never stop the job.

**Layout**

Blocks 1 and 2 as 2 short columns across the top; Figure 6 full width below them, since it
is the picture of exactly what the bullets just said. The figure's footnote carries the
reason deduplication and windowing are separate queries: Spark 4.0.4 will not chain 2
stateful operators in 1 query in update mode.

*No conclusion line — Slide 14 draws it, from the 4 decisions together.*

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Figure 6 | Flow diagram | The two streaming jobs, the three parallel queries, and their four destinations. | **Ready** |

*Caption.* Figure 6. The speed layer: two jobs, three parallel queries.

> **Asset.** `docs/figures/fig-speed-layer.png`.

---

## Slide 14 · 3.4 Four Decisions in the Speed Layer
*Report §3.4*

**Copy**

> **1 · Measured, not defaulted**
>
> - Watermark: **6 h** — taken from the 24 October measurement, not from a default.
>
> **2 · Built to be summed, and to be re-run**
>
> - Windows are fixed, not sliding: each document falls in exactly **1** five-minute cell.
> - Cells can therefore be summed, and merged with the batch.
> - Each update overwrites a cell with an absolute value, so a re-run micro-batch never
>   counts twice.
> - Deduplication and windowing stay separate queries.
>
> **→** All 4 decisions serve one purpose: making a provisional number safe to merge with
> the official one at the boundary on Slide 17.

**Layout**

Blocks 1 and 2 stack in the left half; Table 12, decision → reason, fills the right half,
4 rows. Point back to Figure 3 verbally rather than repeating it on this slide. The model
facts are spoken, not shown: an int8-quantized PhoBERT of 136 MB, about 24 documents a
second on 1 thread, scoring only the summary to keep latency low.

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Table 12 | Four rows | Decision, and the reason for it. | **From report** §3.4 |

*Caption.* Table 12. The four speed-layer decisions.

> **Asset.** Table 12 is copied from §3.4.

---

## Slide 15 · 3.5 Batch Layer
*Report §3.5*

**Copy**

> **1 · Recompute everything, every run**
>
> - **3** steps in sequence; a step starts only if the previous one succeeded.
> - Every run re-reads all raw data, so a late record is counted however late it is.
> - No run has to remember how far the last one got.
>
> **2 · Why that is affordable**
>
> - Computed scores live in their own table, keyed by document + scored text + model name.
> - An anti join finds what has no score yet.
> - Change the model → the key changes → everything is re-scored automatically.

**Layout**

Blocks 1 and 2 as 2 columns across the top; Figure 7 full width below them — the 3 steps
with their durations, the score table and its anti join, the 3 outputs. Put the durations
on the figure, not in the bullets. The numbers that land: the first scoring pass over
**226,105** documents took about **105 min**, and the cleaning step now takes **548 s**.

*No conclusion line — the batch's cost is reported and judged on Slide 22.*

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Figure 7 | Flow diagram | The three steps with their durations, the score table and its anti join, and the three outputs. | **Ready** |

*Caption.* Figure 7. The batch layer: three steps, and the score table that makes
rerunning affordable.

> **Asset.** `docs/figures/fig-batch-layer.png`.

---

## Slide 16 · 3.5 Analytics and Storage Layout
*Report §3.5*

**Copy**

> **1 · What the analytics step builds**
>
> - Topic and entity tagging, from dictionaries of **27** topics and **69** named entities.
> - A comment inherits its parent article's topics, plus any matched in its own text.
> - The press–public gap, topic discovery and the entity graph — parameters in Table 13.
>
> **2 · How the data is laid out**
>
> - Compressed Parquet, partitioned by day.
> - Articles and comments bucketed by article identifier, so the join needs no shuffle.
> - Replication follows value: **2** copies for what cannot be recomputed, **1** for what
>   can.
>
> **→** Bucketing was adopted to remove a shuffle from that join. Slide 23 measures
> whether it bought anything at all.

**Layout**

Block 1 across the top, Table 13 directly under it, full width, 4 rows carrying the
parameters: the gap pivot kept only where there is at least **1** article and **5**
comments; a **5,000**-term vocabulary producing **20** topics; a **7-day** entity graph
with **15** PageRank iterations. Block 2 is a narrow band under the table. The conclusion
points forward, so give it a rule above it.

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Table 13 | Four rows | Output, method and parameters: topic and entity tagging; the press–public gap pivot, kept only where there is at least 1 article and 5 comments; topic discovery over a 5,000-term vocabulary producing 20 topics; a 7-day entity graph with 15 PageRank iterations. | **From report** §3.5 |

*Caption.* Table 13. What the analytics step produces.

---

## Slide 17 · 3.6 Serving Layer and the T Boundary
*Report §3.6*

**Copy**

> **1 · 2 stores for 2 kinds of question**
>
> - A search store, for individual documents.
> - A view store, read by key by the interface.
>
> **2 · A single moving boundary**
>
> - Before T: batch numbers. After T: real-time numbers.
> - Storing the new daily counts, deleting the superseded real-time windows and moving T
>   all happen inside **1** transaction.
>
> **→** That single transaction is why a document is never counted on both sides of the
> boundary, nor on neither — the claim Slide 21 measures.

**Layout**

Figure 8, the mechanism, left; Figure 9, the same thing on the real dashboard on the
morning of 19 December, right — diagram and proof side by side. Blocks 1 and 2 sit above
their own figure. Mark T on both images at the same height, so the eye carries the
boundary from one to the other. If anyone asks about the low 13 December column: the
cluster was shut down that day. Only the timeline is merged at T; the topic, gap,
discovered-topic and graph views come from the batch alone.

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Figure 8 | Diagram | How the interface merges the two branches at the boundary. | **Ready** |
| Figure 9 | Dashboard screenshot | The timeline page on the morning of 19 December: batch columns left of the boundary, the real-time column on the right. | **Ready** |

*Captions.* Figure 8. Merging the two branches at the T boundary. Figure 9. The timeline
page across the boundary.

> **Assets.** `docs/figures/fig-t-boundary.png` and
> `docs/evidence/dashboard-k3s-timeline.png`.

---

# 4. Deployment

## Slide 18 · 4.1 Physical Architecture
*Report §4.1*

**Copy**

> **1 · 4 personal machines, different locations, 1 private network**
>
> - Latency between 2 machines: about **150 ms**.
> - That single fact explains most of the lessons in §6.
>
> **2 · 2 placement principles, both measured**
>
> - Distribute for fault tolerance: Kafka spans **3** machines, so losing **1** still lets
>   data in.
> - Co-locate for speed: the batch and the large stores sit on the **128 GB** machine, next
>   to the data.
>
> **→** The 150 ms link is the constraint that decided placement — and, on Slide 23, which
> optimizations were worth anything at all.

**Layout**

Blocks 1 and 2 across the top. Figure 10, the topology, left; Table 14, the 4 nodes with
threads, memory, role and components, right. Print **150 ms** on the figure itself, on the
link between 2 nodes, so the number sits on the thing it describes instead of in a bullet.

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Figure 10 | Topology diagram | Placement of components on the four nodes. | **Ready** |
| Table 14 | Four rows | Node, processor threads and memory, role, main components. | **From report** §4.1 |

*Captions.* Figure 10. Placement of components on the four nodes. Table 14. Node
specifications and roles.

> **Asset.** `docs/figures/fig-physical.png`.

---

## Slide 19 · 4.2 Deployment Mechanism
*Report §4.2*

**Copy**

> **1 · No component names a machine**
>
> - Nodes carry role labels; workloads ask for a role.
> - Moving a role to another machine is a relabelling.
>
> **2 · Operators, digests, and a gate on every change**
>
> - Stateful services are managed by dedicated operators, not by hand.
> - Images are built automatically and pulled by digest, so every machine runs the same
>   build.
> - Every pull request must pass formatting, linting and the full test suite.
>
> **3 · The same source in 2 environments**
>
> - Development machine and cluster, with no hard-coded addresses anywhere.

**Layout**

Blocks 1, 2 and 3 as a single narrow column of short bullets on the left. Table 15,
service → operator, upper right; Table 16, development machine against cluster, lower
right, 5 rows. Block 3 is the line the 2 tables share, so place it level with the gap
between them.

*No conclusion line — this slide reports how the system is deployed; the payoff is that
the recovery on Slide 24 needed no manual step.*

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Table 15 | Six rows | Component and the operator or controller that manages it. | **From report** §4.2 |
| Table 16 | Five rows | Development machine against cluster: how it runs, Spark, Kafka, storage, passwords. | **From report** §4.2 |

*Captions.* Table 15. How each stateful service is managed. Table 16. The same code in two
environments.

---

## Slide 20 · 4.3 Monitoring and Operations
*Report §4.3*

**Copy**

> **1 · What is watched, and how often**
>
> - Metrics every **30 s**, from the Spark drivers, Kafka and each machine.
> - Shown on a **10-panel** dashboard.
>
> **2 · The check that mattered most**
>
> - For the 24-hour run: a check every **2 min** over nodes, brokers, storage, both
>   streaming jobs and the interface.
> - Plus one more — micro-batches that have stayed open too long.
> - That last check exists because a job can hang while still reporting that it runs.
>
> **3 · What is not in place**
>
> - Alert routing and log aggregation: planned, not enabled.
> - The nightly batch is still started by hand.
>
> **→** Watching state was not enough. Watching progress is what makes the 24-hour result
> on Slide 24 mean anything.

**Layout**

Blocks 1, 2 and 3 stack in a narrow left column, with block 3 in muted type so the
audience sees at a glance which lines are gaps. Figure 11 fills the right two-thirds,
after the bullets it illustrates. The conclusion runs along the bottom under both columns.
Say plainly why the batch is manual: the storage node on machine 2 has to be paused while
the batch runs. That is Lesson 8, and it reappears on Slide 29.

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Figure 11 | Screenshot | The cluster's Grafana dashboard during normal running. | **Ready** |

*Caption.* Figure 11. The cluster's operations dashboard.

> **Asset.** `docs/evidence/grafana-k3s.png`.

---

# 5. Evaluation

## Slide 21 · 5.1 Consistency Between Layers
*Report §5.1*

**Copy**

> **1 · The branches agree to within 0.38%**
>
> - A 2-branch architecture is only correct if the branches agree, so this was measured
>   first.
> - 18 December: the real-time branch counted **1,588** of the **1,594** documents the
>   batch counted.
>
> **2 · All 6 missing documents are accounted for**
>
> - Written **00:30–01:26**, approved only at **08:03** — up to **7.7 h** late.
> - That is **1.6%** of that site's comments, against the **2.2%** predicted in October.
>
> **3 · Counts match, labels differ — by design**
>
> - Article counts match exactly.
> - Their sentiment labels do not: the speed layer scores the summary, the batch scores the
>   whole article.
>
> **→** The disagreement is bounded, explained document by document, and smaller than
> predicted — which is what lets Slide 30 call the architecture correct.

**Layout**

Blocks 1, 2 and 3 as 3 columns across the top, in reading order. Table 17, the
reconciliation by source and site, left; Table 18, the edge-case replay of **2,145**
records, right. Highlight one row of Table 18 — **100** duplicate sends produced exactly
**20** documents — because that row is the proof of "no double counting" promised on
Slide 17.

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Table 17 | Five rows | Real-time against batch counts by source and site, with the shortfall. | **From report** §5.1 |
| Table 18 | Five rows | Edge-case replay of 2,145 records: traffic spike, duplicates, late records, difficult text, malformed. | **From report** §5.1 |

*Captions.* Table 17. Reconciliation of the two branches, 18 December. Table 18. Edge-case
replay results.

> **Assets.** Tables 17 and 18 are copied from §5.1.

---

## Slide 22 · 5.2 Latency and Batch Duration
*Report §5.2, requirements R1 and R5*

**Copy**

> **1 · Real time, measured end to end**
>
> - From a record entering Kafka to the interface returning it.
> - **20** samples, none lost.
> - Median path to the timeline: **90 s**, against a target of **5 min**.
>
> **2 · Search is faster than the numbers**
>
> - The search path crosses **1** processing stage; the aggregate path crosses **3**.
>
> **3 · The nightly chain fits its window**
>
> - All data to 18 December: about **26 min** — **548 s** + **682 s** + **284 s**.
> - Comfortably inside the overnight window, though still started by hand.

**Layout**

Blocks 1 and 2 in the left half with Figure 12 under them; block 3 in the right half with
Figure 13 under it. Each figure comes after the claim it proves. Keep the 5-minute target
line inside the frame of Figure 12, so the headroom is visible rather than asserted.

*No conclusion line — Table 22 on Slide 30 scores R1 and R5 against exactly these
numbers.*

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Figure 12 | Dot plot | Twenty latency samples on both paths against the five-minute target. | **Ready** |
| Figure 13 | Stacked bar | The three batch steps: 548, 682 and 284 seconds. | **Ready** |

*Captions.* Figure 12. End-to-end latency against the target. Figure 13. Duration of the
batch chain.

> **Assets.** `docs/figures/fig-latency.png` and `docs/figures/fig-batch-duration.png`.

---

## Slide 23 · 5.2 Which Optimizations Actually Helped
*Report §5.2, and Lessons 4, 6 and 8*

**Copy**

> **1 · 3 changes, same data, same cluster**
>
> - The third is on the slide because it failed.
>
> **2 · 2 helped; 1 did nothing at all**
>
> - Reads and writes moved onto the compute node → cleaning **3.6× faster**.
> - **1** replica instead of **2** for recomputable data → analytics **4.7× faster**.
> - Bucketing → **2** exchange stages removed from the plan, runtime **unchanged**.
>
> **→** The plan shows what Spark does; the clock shows what it costs. With all executors
> on 1 machine a shuffle is a copy inside that machine and is already cheap — the lesson
> Slide 30 closes on.

**Layout**

Block 1 is one line at the top. Figure 14 fills the middle, full width: 3 before-and-after
pairs, each labelled with its speed-up or its absence, the third pair in the same gray the
palette uses for a superseded value. Block 2 is not repeated beside the figure — the
figure carries those numbers — so the bullets go in the speaker's notes if the template
crowds. Each pair is **1** run per configuration; say so. Do not drop the third pair:
reporting the null result is the point of the slide.

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Figure 14 | Grouped bars | Before and after for each of the three changes, with the speed-up or its absence labelled. | **Ready** |

*Caption.* Figure 14. The three measured optimizations, including the one that did not
work.

> **Asset.** `docs/figures/fig-optimization.png`.

---

## Slide 24 · 5.2 Fault Tolerance and a Real Incident
*Report §5.2, requirement R2*

**Copy**

> **1 · A planned failure**
>
> - The Spark driver and **1** Kafka broker deleted while data was flowing.
> - Both recovered in about **29 s**.
> - Across 2 runs of **2,145** records: nothing lost, nothing duplicated.
>
> **2 · An unplanned one**
>
> - 18 December: machine 2 went offline for **40 min**, without warning.
> - Kafka kept accepting writes on **2 of 3** brokers; neither streaming job restarted.
> - Over the following **24 h** the health script ran **611** times, and the interface
>   answered all **611**.
>
> **→** Kafka handled the loss of a machine as designed. Storage did not fully, because it
> has only **2** data nodes — the first item of availability work on Slide 31.

**Layout**

Blocks 1 and 2 in a left column. Figure 15 — Grafana from 18:45 to 21:30 on 18 December,
broker and node counts falling and recovering while ingestion continues — upper right,
beside block 2, which it proves. Table 19, component → effect, under it. The test suite is
spoken, not shown: **305** tests, all passing on 19 December, run on every pull request.

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Figure 15 | Screenshot | Grafana from 18:45 to 21:30 on 18 December: broker and node counts fall and recover while ingestion continues. | **Ready** |
| Table 19 | Five rows | What happened to Kafka, streaming, the collector, storage and the interface. | **From report** §5.2 |

*Captions.* Figure 15. The cluster during the 40-minute outage. Table 19. Effect of the
outage, component by component.

> **Asset.** `docs/evidence/node2-mat-ket-noi/grafana-k3s.png`.

---

## Slide 25 · 5.3 Sentiment Distribution and the Press–Public Gap
*Report §5.3*

**Copy**

> **1 · Comments are far more negative than articles**
>
> - Negative sentiment: **5.2%** of articles, **27.4%** of comments.
>
> **2 · The gap holds topic by topic**
>
> - Over the **30** days to 18 December the 5 largest gaps were food safety, culture and
>   entertainment, tax, banking, and fuel and electricity.
> - Each between **0.35** and **0.41**, on a scale from **−1** to **+1**.

**Layout**

Two parallel columns: block 1 with Figure 16 under it on the left, block 2 with Figure 17
under it on the right. Align the 2 figures on the same baseline, so claim-and-proof reads
twice over. Blue for articles, orange for comments, as everywhere else in the deck.

*No conclusion line — Slide 26 adds the caveats, and only then can the finding be used.*

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Figure 16 | 100% stacked bars | Positive, neutral and negative shares for articles against comments. | **Ready** |
| Figure 17 | Dumbbell chart | Article and comment scores for the five topics with the largest gap. | **Ready** |

*Captions.* Figure 16. Sentiment distribution, articles against comments. Figure 17. The
five largest press–public gaps.

> **Assets.** `docs/figures/fig-sentiment-distribution.png` and
> `docs/figures/fig-gap-topics.png`.

---

## Slide 26 · 5.3 The Gap on the Dashboard, and How to Read It
*Report §5.3*

**Copy**

> **1 · Every topic, on every day shown**
>
> - 12–18 December: the comment score sits below the article score for all **20** topics on
>   the dashboard.
>
> **2 · Read with care**
>
> - Articles are scored in several chunks and averaged; comments are scored once.
> - Journalistic style differs from spoken language.
> - The model's accuracy on this project's data has **not** been measured.
>
> **→** Comparisons between topics are usable; the absolute score of any single topic is
> not, until that accuracy is measured — the first item of analytical work on Slide 31.

**Layout**

Block 1 across the top, Figure 18 under it filling the right two-thirds. Block 2 and the
conclusion stack in the left column, level with the figure, so the caveats sit beside the
evidence instead of after it. The dashboard interface is in Vietnamese; say so rather than
apologising for it.

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Figure 18 | Dashboard screenshot | The press-versus-public page: comment score below article score on every topic shown. | **Ready** |

*Caption.* Figure 18. The press-versus-public page of the dashboard.

> **Asset.** `docs/evidence/dashboard-k3s-gap.png`.

---

## Slide 27 · 5.3 Topics and the Entity Graph
*Report §5.3*

**Copy**

> **1 · What is being discussed**
>
> - 18 December, most-mentioned: education with **324** documents, traffic with **304**.
>
> **2 · What the unlabelled methods find**
>
> - Topic discovery finds recognizable groups with no labels at all: hospital–doctor–health,
>   price–sell–goods–buy.
> - Some groups stay mixed, because the text is split into syllables, not Vietnamese words.
> - PageRank over the **7-day** co-occurrence graph ranks the United States, Ho Chi Minh
>   City and Donald Trump highest.
> - Entities are matched by name, so "National Assembly" still produces misleading pairs.

**Layout**

Block 1 across the top with Figure 19 under it on the right. Block 2 in the left column;
set its 2 limitation bullets in the palette's gray, so the audience sees at a glance which
lines are findings and which are caveats.

*No conclusion line — both limitations appear as future work on Slide 31.*

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Figure 19 | Dashboard screenshot | Trending topics on 18 December. | **Ready** |

*Caption.* Figure 19. Trending topics on 18 December.

> **Asset.** `docs/evidence/dashboard-k3s-topics.png`.

---

# 6. Lessons Learned and Conclusion

## Slide 28 · 6.1 Operational Lessons
*Report §6.1*

**Copy**

> **1 · 11 lessons, 1 per category**
>
> - One in each category of the course template.
> - Each is based on something that actually happened or was measured — none is general
>   advice.
>
> **2 · One deserves a slide of its own**
>
> - Lesson **7**, because it changed how the team monitors the system.

**Layout**

Block 1 is one line at the top. Table 20 fills the slide, **11** rows at 14 pt or larger:
number, category, the point in 1 line. Block 2 is a single line below the table, pointing
at the row for Lesson 7 — highlight that row and leave the highlight on as the deck moves
to Slide 29.

*No conclusion line — Slide 29 is the conclusion.*

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Table 20 | Eleven rows | Lesson number, category, and the point in one line. | **From report** §6.1 |

*Caption.* Table 20. The eleven lessons.

---

## Slide 29 · 6.1 Lesson 7: "Running" Does Not Mean Making Progress
*Report §6.1, Lesson 7*

**Copy**

> **1 · The symptom**
>
> - Night of 18 December: the sentiment job hung for **37 min**, restarted itself, hung
>   again.
> - The pod stayed in the running state. The log showed no error.
>
> **2 · The diagnosis**
>
> - Ordinary pings succeeded, so the team first concluded wrongly that it was a transient
>   glitch.
> - A thread dump taken while the job was still hung showed the driver resending exactly
>   **1,293 bytes**, forever.
> - Pinging with each packet size in turn found it: packets of exactly **1,395 bytes** were
>   dropped every time, while smaller and larger ones got through.
>
> **3 · The cause, and the fix**
>
> - TCP retransmits a segment at the same size, so a connection that lands on that size
>   hangs forever.
> - Capping the segment size fixed it; both jobs then ran **24 h** with no restart.
>
> **→** Monitor progress, not state — the rule that produced the micro-batch check on
> Slide 20 and makes the 24-hour run on Slide 24 trustworthy.

**Layout**

Blocks 1, 2 and 3 stack in the left column, 1 block per stage of the story. Table 21, what
was tried → what it showed, fills the right half as the spine of the narrative. Build it
in 3 clicks if the template allows, so each block appears with its row. The conclusion runs
full width along the bottom.

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Table 21 | Four rows | What was tried, and what each attempt showed. | **From report** §6.1, Lesson 7 |

*Caption.* Table 21. Finding the cause of the hang.

> **Asset.** Table 21 is copied from §6.1, Lesson 7. The team still does not know why the
> overlay network drops packets of exactly that size; say so rather than glossing over
> it.

---

## Slide 30 · 6.2 Conclusion
*Report §6.2*

**Copy**

> **1 · The score**
>
> - **8** requirements fixed at the start: **6** met, **1** partly met, **2** not met.
>
> **2 · The 2 misses share 1 cause**
>
> - At **5 s** a request, **1 million** comments from a single site need almost **4 days**
>   of continuous crawling.
> - The forum source was dropped rather than bypassed when it enabled bot protection.
> - Both were choices, not failures of the pipeline.
>
> **→** The biggest lesson came from running a distributed system over a high-latency
> network on unreliable machines: scaling out, replicating everything and bucketing only
> pay off when the network allows it — and only measurement tells you whether it does.

**Layout**

Block 1 is one line at the top. Table 22 — R1 to R8, with requirement, target, result and
assessment — directly under it, full width, in the same visual style as Table 2 on Slide 3
so the audience recognises the return. Block 2 is a narrow band under the table. The
conclusion gets its own line at the bottom, in the largest type on the slide: it is the
last thing said before the demo.

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Table 22 | Eight rows | R1 to R8: requirement, target, result, assessment. | **From report** §6.2 |

*Caption.* Table 22. Requirements against measured results.

> **Asset.** Table 22 is copied from §6.2. This closes the loop opened on Slide 3.

---

## Slide 31 · 6.3 Future Work
*Report §6.3*

**Copy**

> **1 · 4 areas — none of it new scope**
>
> - Every item answers a limit this talk has already named.
> - Operations ← Slide 20 · Availability ← Slide 24 · Analytical quality ← Slides 26 and 27
>   · Data ← Slides 5 and 30.
>
> **2 · The items**
>
> - **Operations** — schedule the batch automatically; make the network fix survive a
>   reboot; enable alert routing.
> - **Availability** — replicas for the name node, the view store and the search store.
> - **Analytical quality** — hand-label a sample to measure model accuracy; segment
>   Vietnamese words before topic discovery; disambiguate entity names.
> - **Data** — spread the crawl across categories; add sources with official APIs; switch
>   to monthly partitions to reduce the small-file problem.

**Layout**

Block 1 is 2 lines at the top. Table 23 carries block 2's 4 rows, area → items, so the
bullets live inside the table rather than above it. If the template allows, tint each row
to match the slide the item came from.

*No conclusion line — the whole slide is a forward pointer, and Slide 30 already closed
the argument.*

| # | Visual | Content | Status |
| --- | --- | --- | --- |
| Table 23 | Four rows | Area, and the items in it. | **From report** §6.3 |

*Caption.* Table 23. Future work.

---

# Closing slide

**Copy**

> Live demonstration, then questions.

No visuals. Keep the dashboard open in a second window, on the timeline page.

---

# Backup slides

Unnumbered, placed after the closing slide.

| Backup | Content | Source |
| --- | --- | --- |
| B1 | Components, technologies and versions | §3.1 |
| B2 | Per-source statistics: comments per article, median lengths, reply rate, moderation delay | §2.1 |
| B3 | Sample 3, the forum post | §2.1 |
| B4 | The six groups of Spark techniques and where each is used | Appendix A |
| B5 | Execution plan of the article–comment join, bucketing on and off | Appendix A |
| B6 | Reproduction procedure and the evidence files | Appendix B |
| B7 | The other ten lessons, one slide each if asked | §6.1 |
| B8 | Search page of the dashboard | `docs/evidence/dashboard-k3s-search.png` |
| B9 | Grafana across the 24-hour run | `docs/evidence/24h-sang/`, `24h-trua/`, `24h-toi/`, `24h-sang-19/` |
| B10 | Security: what was done and what was not | §6.1, Lesson 10 |

---

# Figure inventory

All nineteen images exist. Nine were drawn for this deck from numbers already recorded in
the report and the evidence directory; the rest were already in the repository.

| Figure | File | Origin |
| --- | --- | --- |
| 1 | already placed on the built Slide 1 | screenshot taken by the team |
| 2 | `docs/figures/fig-dataset.png` | drawn from §2.1 |
| 3 | `docs/figures/fig-watermark.png` | drawn from §2.2 and §5.1 |
| 4 | `docs/figures/fig-cleaning-funnel.png` | drawn from §2.2 and §5.2 |
| 5 | `docs/figures/fig-architecture.png` | already in the repository |
| 6 | `docs/figures/fig-speed-layer.png` | drawn from §3.4 |
| 7 | `docs/figures/fig-batch-layer.png` | drawn from §3.5 and §5.2 |
| 8 | `docs/figures/fig-t-boundary.png` | already in the repository |
| 9 | `docs/evidence/dashboard-k3s-timeline.png` | already in the repository |
| 10 | `docs/figures/fig-physical.png` | already in the repository |
| 11 | `docs/evidence/grafana-k3s.png` | already in the repository |
| 12 | `docs/figures/fig-latency.png` | drawn from `docs/evidence/latency-k3s.json` |
| 13 | `docs/figures/fig-batch-duration.png` | drawn from §5.2 |
| 14 | `docs/figures/fig-optimization.png` | drawn from §5.2 |
| 15 | `docs/evidence/node2-mat-ket-noi/grafana-k3s.png` | already in the repository |
| 16 | `docs/figures/fig-sentiment-distribution.png` | drawn from §5.3 |
| 17 | `docs/figures/fig-gap-topics.png` | drawn from §5.3 |
| 18 | `docs/evidence/dashboard-k3s-gap.png` | already in the repository |
| 19 | `docs/evidence/dashboard-k3s-topics.png` | already in the repository |

The nine new figures share one palette: blue for articles and for the chosen or improved
value, orange for comments and for values observed in production, gray for superseded
values, red for a threshold and for negative sentiment. The palette was checked for
colour-blind separation before the figures were drawn, and every figure carries labels so
no value depends on colour alone.

---

# Cut list

**For 20 minutes,** remove in this order. Each removed slide either repeats a point made
elsewhere or holds a single table that fits on a neighbour.

1. Slide 16, analytics and storage layout. Fold Table 13 into backup B4.
2. Slide 31, future work. Fold the four lines into Slide 30.
3. Slide 19, deployment mechanism. Keep Tables 15 and 16 as backup.
4. Slide 8, data characteristics C5 to C10. Cover two of them in one sentence on Slide 7.
5. Slide 27, topics and the entity graph. Mention the finding on Slide 26.

That leaves 26 slides.

**For 15 minutes,** also remove:

6. Slide 11, data contracts. Fold Table 9 into Slide 12.
7. Slide 14, the four speed-layer decisions. Say the watermark one aloud over Figure 6.
8. Slide 6, record samples. Show one sample inside Slide 5.
9. Slide 4, scope and limitations. Fold the two unmet requirements into Slide 30.
10. Table 18 on Slide 21. Keep the reconciliation table alone.

That leaves 21 slides, and the argument still runs end to end: problem, data, two
branches, deployment, agreement between the branches, performance, the finding, and the
score against the requirements.
