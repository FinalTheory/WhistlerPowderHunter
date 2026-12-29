# Whistler Powder Hunter

English | [中文](#中文)

[DEMO](https://whistler.finaltheory.me/)

<img src="https://raw.githubusercontent.com/FinalTheory/WhistlerPowderHunter/refs/heads/main/demo.jpg" style="zoom:30%;" />

## English

Whistler Powder Hunter is a ski-focused weather decision project that turns raw forecast charts into actionable ski decisions. It comes from the idea that modern multimodal LLMs seem remarkably good at extracting structured meteorological meaning from forecast images.

When given multiple sources, explicit time labels, and a narrow decision scope, they can often synthesize storm evolution, model convergence, and the risk factors that actually matter for skiing in a way that approaches manual expert adjustment rather than generic consumer weather products.

For unstable PNW storm systems, this AI expert system is often more useful than relying on "scam" snowfall websites that compress complex weather dynamics into a few neat but misleading numbers.

Refer to [An In-Depth Guide to Whistler Weather Forecasts](https://blog.finaltheory.me/en/research/whistler-weather-forecast.html) for more background knowledge.

The product is designed around two decision horizons:
- Tactical decisions (0-72h): first chair / first tracks timing, alpine wind-closure risk, visibility on open terrain, snowline/phase impact on snow quality.
- Strategic planning (5-14d): whether a persistent dry regime is likely to break and when.

### How Is This Project Different From OpenSnow?

- At its core, this project is a local expert built specifically for Whistler, not a generic forecast portal covering many resorts. The goal is not broader coverage; it is to understand one mountain better.
- OpenSnow also uses multiple models, but many of its multi-model views still collapse the problem into single-point numbers. In the PNW, that is often not enough. A temperature plume scattering around 0C may look information-rich, but when snow quality depends on small warm/cold shifts, the real question is not just that models disagree. The real question is which evolution is actually more plausible for Whistler. Single-point output does not answer that well.
- This project explicitly uses local heuristics that are more useful in Whistler, such as how 1000-500 mb thickness contours relate in practice to snowline. These are not universal formulas, but for Whistler they are often more decision-relevant than abstract model output.
- Many of the most useful weather-window judgments live only in the heads of local skiers who chase powder all season. For example: whether a short dry window can still be caught before a broad warm push, what level of wind alpine lifts can realistically tolerate, which storms are technically snowy but still not worth chasing, and when no new snow can still be worth a first-chair push because alpine didn't open the previous day and left carry-over powder behind. If that knowledge is not written down into prompts and decision logic, even a very capable forecast model will only sound smart rather than produce genuinely useful local judgment.

### Design Approach

System structure:
- Frontend: a lightweight validation UI for grouped forecast images and generated conclusions.
- Backend: a Python workflow that fetches model and sensor data, runs one ephemeral Codex App Server thread per forecast, and renders output to `index.html`.

The backend architecture is scheduler + specialist analysis:
- Stage 1 (routing): choose tasks from RWDI, Avalanche Canada charts, recent snow and lift history, and station observations.
- Stage 2 (analysis): add images for the selected tasks to the same thread and produce bilingual conclusions.
- When the analysis returns `need`, add up to six available charts from the run's inventory that the thread has yet to receive. The model may request up to three supplemental batches. The third batch closes image requests and requires a final bilingual report. Unfulfilled requests and evidence gaps are logged.
- Observed context such as sensor data, lift history, and snowfall/base history will also be injected to help identify carry-over powder setups. Whistler Peak's live snow report adds the issue time, rolling 12h/24h/48h/7d snowfall and base depth. Overlapping totals are kept separate. Daily history remains available if the live feed fails.

Task dimensions:
- [`PATTERN_TASK`](prompt/PATTERN_TASK.txt)
- [`PRECIP_EVENT_TASK`](prompt/PRECIP_EVENT_TASK.txt)
- [`THERMAL_PHASE_TASK`](prompt/THERMAL_PHASE_TASK.txt)
- [`WIND_OPERATION_TASK`](prompt/WIND_OPERATION_TASK.txt)
- [`DECISION_TASK`](prompt/DECISION_TASK.txt)

### Core Principles

- Decision-first output over generic weather commentary.
- Trend-first interpretation over single deterministic numbers.
- Minimum necessary inputs to avoid redundant context.
- Explicit uncertainty and model divergence in every conclusion.

### UI For Fast Validation

The UI is intentionally designed for quick human double-check after LLM output:
- A top summary panel presents the model conclusion in plain language, including status and uncertainty.
- Forecast images of multiple models are grouped by decision dimension (regional precipitation, wind trend, global pattern) so users can verify the conclusion against the exact evidence.
- Frames are labeled with model run and valid time metadata in both UTC and Whistler local time, to reduce misread risk and make duplicate or missing inputs obvious.
- Time slider and side-by-side layout let users quickly inspect trend continuity and model divergence without digging through raw files.

The practical goal is simple: let users do a rapid second-pass sanity check.

Human brains do not consume tokens anyway :)

### Regular upload arrival planning

The forecast covers two days, but arrival planning uses only tomorrow in Whistler local time. Python inserts a local arrival target after the TL;DR and before the detailed analysis only for GO or GO_WITH_RISK. Use fresh snow by opening (low + 0.75 × range width) plus untracked carry-over from before that accumulation. Below 20 cm allow 60 minutes, from 20 through 30 allow 75, above 30 allow 90. Clear mornings add 15 minutes from 10 cm up. Observed road snow or overnight/approach precipitation with freezing level ≤600 m north of Squamish adds up to 20 minutes within the **90-minute total cap**. Weekdays and wind holds do not reduce demand. This is a heuristic without live traffic data. Open the ? beside the arrival heading for Google Maps timing, stops and local lift-line tips. The static API retains the short drive note.

The static feed exposes `reports[].arrivals` (empty if no advice). Times follow the [published winter base lift schedule](https://www.whistlerblackcomb.com/explore-the-resort/about-the-resort/hours-of-operation.aspx) in `context/arrival.py`. Update REGULAR_HOURS each season. Outside known dates only relative times are given. First Tracks requires a separate policy.

### Forecast archive and operations reviews

Open **Archive** beside the language toggle to browse by Whistler date. Each date uses the latest edition, preferring the afternoon update when available. The generator embeds forecasts and reviews in the static HTML. Only the latest edition per day is embedded for today and the preceding 13 Whistler dates. Successful publication removes older forecast and review files. Charts follow their own retention policy.

Every forecast includes compact current WBOPS messages from Whistler Peak. After the scheduled morning forecast, a separate text-only Codex call compares yesterday's lift history, daily snow and dated bulletins with the last forecast of each of the two preceding days. The dated review appears below the archived Synopsis. Missing reviews with matching forecasts are retried on the next two mornings. Missing observations remain unverified. Daily snowfall and overnight powder estimates can cover different periods.

### Public forecast JSON

[GET /api/forecast.json](https://whistler.finaltheory.me/api/forecast.json) is a static UTF-8 feed with cross-origin read access. It updates after each publication and review. Version 1 includes `timezone` and `reports`, newest first, one edition per Whistler date over 14 days. Each report has an `id`, an ISO 8601 `issued_at`, bilingual `summary_text` and `summary_html` (keys `en`, `zh`), and `reviews` keyed by target date. Each review contains bilingual `observed` and `comparison` fields. Missing dates have no published review yet.

### Forecast Philosophy

- Read trends, not isolated numbers. In coastal mountains, exact values like snowfall totals or freezing-level snapshots can be misleading if detached from system evolution.
- Treat freezing level as a structural signal, not a single truth number. We care more about air-mass movement, trend speed, and persistence than one timestamp value.
- Prioritize physically consistent signals: synoptic pattern, phase trend, wind evolution, and terrain interaction.
- Use model convergence as a practical confidence cue. If timing/track/thermal signals converge across models, decision confidence improves; if they diverge, keep the range wide.
- Keep a strong separation between forecast model output and observed reality. Models are guidance; station observations and actual accumulation are the final truth.
- Focus on Whistler-relevant first chair decisions: tomorrow daytime ski quality, tomorrow-night precipitation behavior, and conditions into daytime of the following day.

Reference context for users:
- For short-term tactical reads, many local skiers follow updates from `@powderpicker`.
- RWDI synopsis (Peak Live) is treated as a useful professional short-term source and should be distinguished from generic tourist-facing forecasts.

### Scope and Boundaries

- This project supports in-bounds ski weather decisions; it does not provide backcountry avalanche travel guidance.
- The system prioritizes trend and risk interpretation rather than deterministic single-point forecasts.

### VPS deployment

The generator needs Python 3.12 or later, the packages in `requirements.txt`, and the Codex CLI signed in to ChatGPT. The App Server integration was verified with CLI 0.171.0. Run `python main.py --debug --out /path/to/output` to generate one report. Add `--no-gpt` to save the inputs to `debug/message.txt` without a Codex call. Codex uses the account's available usage. The application selects ChatGPT sign-in and excludes API key environment variables. See [Codex authentication](https://developers.openai.com/codex/auth) and [Codex App Server](https://developers.openai.com/codex/app-server).

The included [systemd unit](deploy/whistler-powder-hunter.service) runs the generator as `god`. It generates a report at startup, then at about 10:00 Vancouver time daily, with an additional run around 16:30 when the report requests one. Failed chart manifests are retried after 15 and 60 seconds. The generator uses available charts from the selected runs and logs gaps. A failed scheduled forecast gets two more attempts after 5 and 15 minutes. If all morning attempts fail, the afternoon run is enabled. Debug runs with `--no-gpt` leave the published page intact. When Whistler Peak's snow history is unavailable, the generator still includes lift history and labels missing snow observations in the analysis inputs.

The app lives at `/home/god/services/whistler`, with its virtual environment in `.venv` and the Codex CLI at `bin/codex`. The service can read the app directory and stores its writable state in `/var/lib/whistler`. Codex keeps its login state in the private `/var/lib/whistler/codex` directory. The included [Nginx configuration](deploy/nginx.conf) serves reports and forecast images from `/var/lib/whistler/public`. The site's certificate uses Certbot webroot validation at `/var/lib/whistler-acme`.

On the VPS:

```sh
systemctl status whistler-powder-hunter.service
journalctl -u whistler-powder-hunter.service -n 60 --no-pager
runuser -u god -- env HOME=/var/lib/whistler CODEX_HOME=/var/lib/whistler/codex /home/god/services/whistler/bin/codex login status
certbot renew --cert-name whistler.finaltheory.me --dry-run
```

If ChatGPT authentication expires, renew the service login with `runuser -u god -- env HOME=/var/lib/whistler CODEX_HOME=/var/lib/whistler/codex /home/god/services/whistler/bin/codex login --device-auth` and complete the browser prompt. Restart the service to generate a fresh report immediately.

### Roadmap

- Stabilize task routing behavior across different weather regimes.
- Add strict image-budget and on-demand fetch control.
- Build verification loops against observations and outcomes.
- Incorporate community reports to improve local signal quality.

---

## 中文

Whistler Powder Hunter 是一个面向滑雪决策的天气分析项目，目标是把「看天气图」变成「可执行的滑雪决策」。如今的多模态 LLM 非常擅长从气象预报图像中提取结构化语义信息。只要给它多个信息源、清晰的时间标签，以及足够收敛的问题范围，它往往就能把风暴系统演变、模型收敛程度和真正影响滑雪决策的风险因素整合起来，表现得接近人工经验修正，而不是普通消费级天气产品那种“看数字说话”。对于 PNW 这种风暴路径和相态变化都很不稳定的区域，这种AI专家系统比单纯把复杂天气变化压缩成几个整齐数字的“诈骗”网站更有参考价值。

请阅读[惠斯勒天气预报深度指南](https://blog.finaltheory.me/research/whistler-weather-forecast.html)了解更多背景知识。

项目核心关注两类问题：
- 短期战术决策（0-72h）：是否值得顶门冲粉、是否可能强风关 alpine、开阔地形能见度风险、雪线/相态是否恶化雪质。
- 中期规划决策（5-14d）：在持续少雪窗口下，是否存在明确的天气形势转折信号，是否建议规划一趟欧洲/日本旅行。

### 这个项目与 Open Snow 有什么区别？

- 本质上，这个项目就是一个只服务 Whistler 的 local expert，而不是一个覆盖很多雪场的通用预报门户，它的目标是“把一个山头看得更明白”。
- OpenSnow 当然也做多模型，但其本质上仍然是单点数值展示，对 PNW 来说，这往往不够。比如一个围绕 0C 上下发散的温度面条图，看起来信息量很大，但雪质恰恰就取决于这点上下波动。真正关键的问题不是“模型分散了”，而是“哪种演变对 Whistler 这座山更合理”。单点数值本身回答不了这个问题。
- 这个项目会显式使用一些只在本地适用的经验规律，例如 1000–500 mb thickness contours 与雪线之间的对应关系。它们不是放之四海而皆准的普适公式，但对 Whistler 的局地判断往往比抽象的模式输出更有决策意义。
- 很多真正有用的天气窗口经验，只存在于本地常年冲粉雪友的脑子里。比如大范围升温前是否还能抓到一小段干粉窗口、alpine lifts 大概能承受到什么量级的风、什么样的 storm technically 有雪但其实不值得追、没有新雪的时候因为前一天 alpine 没开所以也值得去顶门……这些知识如果不被人工写进 prompt 和 decision logic，再花哨的模型也只能“看起来懂了”，而无法输出真正有用的本地经验。

### 设计思路

系统结构：
- 前端：用于快速校验结论的轻量 Web UI，展示分组气象图与分析结果。
- 后端：Python 流水线负责抓取模型和传感器数据，每份预报使用一个临时 Codex App Server 会话，最后渲染输出到 `index.html`。

后端系统采用任务调度 + 专项分析的思路：
- 第一层（调度）：根据 RWDI 文本、Avalanche Canada 图像、降雪和缆车历史以及气象站实况选择任务。
- 第二层（分析）：在同一会话中补充选中任务的图像，输出中英文气象总结与更新频率建议。
- 如果分析返回 `need`，系统会从本轮图像清单中追加最多六张尚未传入会话的图，每份报告最多补三轮。第三轮必须输出最终双语报告，未满足的请求和证据缺口记入日志。
- 系统也会注入运营数据，例如传感器读数、缆车运行历史和 snowfall/base history，用来辅助识别 carry-over powder 场景。另读取 Whistler Peak 实时雪报的发布时间、过去 12/24/48 小时及 7 天降雪量和雪底厚度。重叠时段不累加，实时接口失效时仍使用历史数据。

每天约 10:00 生成报告，按需在 16:30 加跑（温哥华时间）。获取图表清单失败时，程序分别等待 15 秒和 60 秒后重试，只使用本轮选中的可用图表，并记录缺口。整轮失败时分别等待 5 分钟和 15 分钟重试。上午重试耗尽后保留下午的运行机会。`--debug --no-gpt` 只保存调试输入，不发布报告。

当前任务维度：
- [`PATTERN_TASK`](prompt/PATTERN_TASK.txt)
- [`PRECIP_EVENT_TASK`](prompt/PRECIP_EVENT_TASK.txt)
- [`THERMAL_PHASE_TASK`](prompt/THERMAL_PHASE_TASK.txt)
- [`WIND_OPERATION_TASK`](prompt/WIND_OPERATION_TASK.txt)
- [`DECISION_TASK`](prompt/DECISION_TASK.txt)

### 核心原则

- 决策优先：优先输出对滑雪决策真正有价值的信息，而非泛化天气描述。
- 趋势优先：强调系统演变与时间窗口，不执着单点数值。
- 最小必要信息：按需使用图像与数据，避免冗余输入。
- 显式不确定性：结论必须包含模型分歧与不确定边界。

### 用于快速检验结论的 Web UI

这个 UI 的设计目标是让用户在看完 LLM 结论后，能够快速做一次人工复核：
- 顶部总结区先给出结论、状态和不确定性，先看结论再看证据。
- 多模型图像按决策维度分组（区域降水、风场趋势、全球背景场），方便用户针对性核验。
- 每张图都带 model run 和 valid time（UTC + 惠斯勒当地时间）标签，能快速发现图像重复、缺失或时间戳错位。
- 时间滑块 + 并排布局可以快速检查趋势连续性和多个模型发散程度，而不必肉眼逐个对比。

目标很简单：让结论可被快速二次校验。毕竟人脑不消耗 token :)

### 常规顶门

天气预报和冲粉判断覆盖两天。仅当惠斯勒当地的明天为 GO 或 GO_WITH_RISK 时，才在 TL;DR 之后、详细分析之前给出明天的抵达建议。模型提取气象条件，Python 将开门前新增雪量（区间下限 + 区间宽度 × 75%）与此前未被滑过的留存粉雪相加。低于 20 cm 提前 60 分钟，20 至 30 cm 提前 75 分钟，超过 30 cm 提前 90 分钟。达到 10 cm 且早上明显晴朗时增加 15 分钟。若 Squamish 以北 99 号公路已有积雪，或夜间至抵达前有降水且同期零度层 ≤600 米，增加最多 20 分钟。**总计最多提前 90 分钟**。工作日、大风及高山缆车停运风险均不减时。此为经验估计，未接入实时车流。点击标题旁的问号可查看 Google Maps 估时、途中停留和缆车排队经验。静态 API 保留简短车程说明。

静态 JSON 的 `reports[].arrivals` 提供当地时间，无建议时为空数组。每季按[官方山脚缆车时间](https://www.whistlerblackcomb.com/explore-the-resort/about-the-resort/hours-of-operation.aspx)更新 `context/arrival.py` 的 REGULAR_HOURS，未知日期仅显示提前量。First Tracks 将另行制定规则。

### 历史预报与复盘

语言切换按钮右侧的“历史预测”按惠斯勒当地日期列出每天最后一版预报，有下午版时优先使用下午版。预报与复盘直接嵌入静态 HTML，保留今天和此前 13 个当地日期，每天只嵌入最后一版。发布成功后自动清理过期预报和复盘文件，气象图单独清理。每次预测都读取精简后的 WBOPS 实时公告。每天上午预报运行后，独立任务结合昨天的缆车记录、每日降雪和运营公告，对比前两天每天最后一版预报。复盘显示在历史报告的 Synopsis 下方，原文保留。遗漏的复盘会在随后两个上午补试。缺乏实况支持的判断标为无法验证。

### 公开预报 JSON

[静态 JSON 接口](https://whistler.finaltheory.me/api/forecast.json) 支持跨域读取，预报和复盘发布后自动更新。最近 14 天每天保留最后一版，按发布时间倒序排列。`reports[0].summary_text.zh` 是最新中文纯文本，`summary_html` 保留表格等排版。`reviews` 以目标日期为键，包含实况 `observed` 和对照结果 `comparison`，均提供 `zh` 和 `en`。尚未复盘的日期不出现在该字段中。

### 预报方法论

- 读趋势而不是用数值诈骗。沿海山脉环境下，脱离系统演变去看降雪量、雪线等单点数字，容易误判。
- 雪线是结构信号，不是单一真值。更重要的是冷暖气团推进方向、速度和持续性。
- 优先关注物理上连贯的信号：大尺度背景、相态趋势、风场变化与传感器读数结合。
- 把模型收敛当作实用置信度信号：多模型在时间、路径、温度趋势上趋同，判断才更稳；发散就要扩大区间。
- 明确区分模型与实况：模型是参考，山顶传感器与 snow ruler 实际降雪才是最终事实。
- 聚焦 Whistler 顶门的真实决策窗口：明天白天雪况、明晚降水行为，以及到后天白天为止的条件判断。

用户参考语境：
- 短期战术判断中，很多本地滑雪者会参考 `@powderpicker` 的更新。
- Peak Live 上的 RWDI Synopsis 可作为相对专业的短期信息源，需要与游客导向预报区分看待。

### 项目边界

- 本项目面向站内滑雪决策信息聚合，不提供 backcountry 雪崩行动建议。
- 本项目强调趋势判断与风险识别，不承诺单点定量预报。

### 路线图

- 完成稳定的任务调度层，提升不同天气情境下的任务选择一致性。
- 完善图像预算与按需请求机制，控制上下文成本。
- 建立历史复盘体系，持续校正模型偏差。
- 加入社区实况反馈，提升局地判断质量。
