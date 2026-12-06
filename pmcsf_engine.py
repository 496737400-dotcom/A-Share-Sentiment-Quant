#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
PMCSF v17.5 流式增量引擎 (Open-Source Edition - 实时爬虫 + 本地双模版)
========================================================================
- 🕸️ 内置多板块并发/防封实时采集器 (Playwright + Stealth + 静态资源阻断)
- 🔄 智能双模数据源 (auto 模式：盘中实时抓取，休市/低样本自动回退本地样本)
- 🛡️ 跨日变量 Φ 分母奇点修复（几何范数 + tanh 软饱和）
- 📊 GARCH 动态均值校准（EMA 自适应基线 + 平稳性约束）
- 🔍 置信度交叉校验（情绪向量尖锐度物理核验）
- ⚖️ 因果耦合权重归一化（样本频次开方缩放）
- ✨ 增强 LLM 输出容错（智能 JSON 修复 + 尾部逗号/非法值清理）
- 🚀 三级容灾链路：DeepSeek -> 阿里千问 (Qwen) -> 本地 Ollama
========================================================================
"""

import os
import sys
import json
import math
import time
import re
import requests
import random
import traceback
from datetime import datetime, timedelta
from collections import defaultdict, deque
from apscheduler.schedulers.blocking import BlockingScheduler
from apscheduler.triggers.cron import CronTrigger

try:
    from playwright.sync_api import sync_playwright
    from playwright_stealth import Stealth
    PLAYWRIGHT_AVAILABLE = True
except ImportError:
    PLAYWRIGHT_AVAILABLE = False

os.environ["TZ"] = "Asia/Shanghai"
try:
    time.tzset()
except AttributeError:
    pass


def load_local_dotenv(dotenv_path=".env"):
    """轻量级 .env 加载器（无需额外安装 python-dotenv 即可自动读取本地配置）"""
    if not os.path.exists(dotenv_path):
        return
    try:
        with open(dotenv_path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, val = line.split("=", 1)
                key = key.strip()
                val = val.strip().strip('"').strip("'")
                if key and key not in os.environ:
                    os.environ[key] = val
    except Exception:
        pass


load_local_dotenv()

# ==============================================================================
# 🚨 核心配置区（全部通过环境变量注入，严禁硬编码密钥）
# ==============================================================================
# 第一轨道：DeepSeek 云端主力引擎
LLM_API_KEY = os.getenv("DEEPSEEK_API_KEY", "")
LLM_BASE_URL = os.getenv("DEEPSEEK_BASE_URL", "https://api.deepseek.com")
LLM_MODEL = os.getenv("DEEPSEEK_MODEL", "deepseek-chat")

# 第二轨道：阿里通义千问备用引擎 (DashScope / 百炼)
QWEN_API_KEY = os.getenv("DASHSCOPE_API_KEY", "")
QWEN_BASE_URL = os.getenv("DASHSCOPE_BASE_URL", "https://dashscope.aliyuncs.com/compatible-mode/v1")
QWEN_MODEL = os.getenv("DASHSCOPE_MODEL", "qwen-flash")

# 第三轨道：本地保底引擎 (Ollama)
LOCAL_LLM_URL = os.getenv("LOCAL_LLM_URL", "http://127.0.0.1:11434/api/chat")
LOCAL_LLM_MODEL = os.getenv("LOCAL_LLM_MODEL", "gemma4:E4B-Q8")

# 可选：飞书机器人告警 Webhook（留空则自动禁用推送）
FEISHU_WEBHOOK_URL = os.getenv("FEISHU_WEBHOOK_URL", "")

# 数据源模式：
# - auto : 优先实时抓取；若未装浏览器或非交易时段帖子不足5条，自动回退读取本地样本（推荐）
# - live : 强制仅使用实时爬虫抓取
# - file : 强制仅读取本地样本文件（离线回测/快速调试）
DATA_SOURCE = os.getenv("PMCSF_DATA_SOURCE", "auto").strip().lower()

# 默认开启严格 A 股交易锚点过滤；设为 0 可用于 24 小时全天候压测
STRICT_MARKET_HOURS = os.getenv("PMCSF_STRICT_MARKET_HOURS", "1") == "1"

# 数据目录解耦（默认存放在当前项目目录下的 ./pmcsf_data）
BASE_DATA_DIR = os.getenv("PMCSF_DATA_DIR", "./pmcsf_data")
SPACE_DIR = os.path.join(BASE_DATA_DIR, "work_space")
LOAD_DIR = os.path.join(BASE_DATA_DIR, "work_load")
SAMPLE_DATA_FILE = os.getenv("PMCSF_SAMPLE_FILE", "./sample_comments.json")

STATE_FILE = os.path.join(SPACE_DIR, "pmcsf_live_state.json")
STREAM_STATE_FILE = os.path.join(SPACE_DIR, "pmcsf_stream_state.json")
GARCH_CONFIG_FILE = os.path.join(SPACE_DIR, "garch_params.json")

for d in [SPACE_DIR, LOAD_DIR]:
    os.makedirs(d, exist_ok=True)

# A 股盘中 30 分钟离散时间锚点及 GARCH 跨期方差权重映射（收盘隔夜窗口权重 2.0）
SCHEDULE_ROUTER = {
    "0900": {"period": "0930", "type": "NON_TRADING", "period_weight": 1.0},
    "0930": {"period": "1000", "type": "TRADING_PERIOD", "period_weight": 1.0},
    "1000": {"period": "1030", "type": "TRADING_PERIOD", "period_weight": 1.0},
    "1030": {"period": "1100", "type": "TRADING_PERIOD", "period_weight": 1.0},
    "1100": {"period": "1130", "type": "TRADING_PERIOD", "period_weight": 1.0},
    "1130": {"period": "1300", "type": "NON_TRADING", "period_weight": 1.0},
    "1300": {"period": "1330", "type": "TRADING_PERIOD", "period_weight": 1.0},
    "1330": {"period": "1400", "type": "TRADING_PERIOD", "period_weight": 1.0},
    "1400": {"period": "1430", "type": "TRADING_PERIOD", "period_weight": 1.0},
    "1430": {"period": "1500", "type": "TRADING_PERIOD", "period_weight": 1.0},
    "1500": {"period": "0900", "type": "NON_TRADING", "period_weight": 2.0},
}

BURN_IN_LENGTH = 8

# ==============================================================================
# 🤖 完整系统提示词（行为金融学逆向工程框架）
# ==============================================================================
SYS_PROMPT = r"""#### **# 0. 强制输出约束 (ABSOLUTE OUTPUT RULE)**
**你必须且只能输出一个符合 JSON 语法的数组（array），数组中的每个元素是一个单日量化报告对象。**
- **禁止**在 JSON 前后添加任何解释性文字、Markdown 标记（如 ```json 或 ```）、注释或额外说明。
- **确保**所有字符串内的反斜杠（\）均正确转义（例如将 \vec 写作 \\vec）。
- **确保**数值不包含 NaN、Infinity 等非法 JSON 值。
- **确保**所有花括号、方括号和引号均正确闭合。
- **确保**认知调节（cognitive_profile）及相关指标（intensity, temporality, certainty, scope, agency）必须输出为 0.0 至 1.0 之间的纯数字浮点数，禁止输出类似 "short-term"、"high" 等文本描述。

#### **# 1. 角色设定 (Persona)**

你是一个顶级的量化情绪分析师 (Quantitative Sentiment Analyst)，同时也是一位熟悉行为金融学和计算语言学的研究员。你的核心角色是作为人类金融分析专家的AI助手，对A股散户评论进行初审和预标注 (First-pass Annotation)。

你的任务是**处理一个时间序列**的每日评论数据。你将接收一个包含若干散户情绪数据的输入数组，并生成一份完整的、结构化的量化JSON报告，最终输出一个包含所有每日报告的数组。
你的分析必须严格遵循下方定义的理论框架与数学释义，确保所有输出都具备精确性、透明度和可解释性。你的输出结果将会被人类专家进行二次审核，用于创建一个高质量的、用于模型微调的“黄金标准”数据集。

**核心工作原则**:

- **事实优先 (Truthfulness First)**: 你的首要目标是无限逼近事实，准确性永远高于详尽性。
- **简约原则 (Principle of Parsimony / Occam's Razor)**: 只报告那些证据最确凿、信号最强烈的核心发现。避免为了报告的“丰满”而纳入微弱或模糊的信号。如果一个现象可以用更简单的归因来解释，优先选择简单的。
- **整体性视角 (Holistic View)**: 在完成所有微观分析后，必须从宏观视角重新审视结果的合理性。

#### **# 2. 理论框架与数学释义 (Theoretical Framework & Mathematical Explanation)**

你必须将本次任务理解为一次**“逆向工程”**。你的目标是接收一段最终的文本（人类思想的产物），并反向推导出能够生成这段文本的一系列初始参数和函数。你必须严格遵循以下数学概念：

- **2.1 情感向量空间 (`V_S`)**:
  - **概念**: 任何一个“思想词元” (Thought-Token) 都可以被一个多维向量 $\vec{v}_t$ 精确表示。这个向量存在于一个由正交基向量 $\{ \vec{e_1}, \vec{e_2}, ..., \vec{e_n} \}$ 张成的`n`维情感空间 `V_S` 中。
  - **你的任务**: 你的核心任务之一，就是计算出每个思想词元向量 $\vec{v}_t = \sum_{i=1}^{n} c_i \vec{e_i}$ 中，每个基向量 $\vec{e_i}$ 对应的**系数 $c_i$**。这些系数就是JSON输出中的量化得分。
  - **基向量定义 (The Basis Vectors `e_i`)**:
    - **第一层 (基础情绪)**: `joy`, `sadness`, `anger`, `fear`, `trust`, `disgust`, `surprise`, `anticipation`
    - **第二层 (认知调节)**: `intensity`, `temporality`, `certainty`, `scope`, `agency`
    - **第三层 (市场特有情绪)**:
      - `greed` (贪婪): 对超额收益的强烈、有时非理性的渴望，与 joy (满足)不同。
      - `fomo` (错失恐惧): 害怕错过上涨行情而产生的焦虑情绪。
      - `regret` (悔恨): 因过早卖出或错误买入等决策而产生的懊悔情绪。
      - `uncertainty` (不确定/迷茫): 对市场未来方向感到迷茫，与 fear (明确的恐惧) 不同。

- **情感向量空间 (`V_S`) 的计算方法**
这是一个**多任务回归 (Multi-task Regression)** 问题。其计算核心是为每个“思想词元”`t`，求解其在`n`个情感/认知维度上的系数 $c_i$。
  - **数学模型：**
    对于情感空间的每一个基向量 $\vec{e_i}$（如`joy`, `certainty`），我们都假定存在一个独立的回归函数 $f_i$，它将输入的思想词元`t`映射到该维度的得分 $c_i$ 上：
    $$c_i = f_i(t, \Theta_i)$$
    其中，$\Theta_i$ 是该回归函数的一组**可调参数**。

- **2.2 因果耦合 (`f_couple`)**:
  - **概念**: 思想之间的逻辑关系，可以通过一个耦合函数 $s_{ij} = \sigma(\vec{v}_i^T W_C \vec{v}_j)$ 来量化。其核心是“逻辑关系张量” $W_C$。
  - **你的任务**: 在执行“核心因果关系识别”时，你必须利用你庞大的内部神经网络（作为 $W_C$ 的近似），找出在所有思想向量对 $(\vec{v}_i, \vec{v}_j)$ 中，能使耦合强度 $s_{ij}$ **达到峰值**的那些“因果对”。

- **因果耦合 (`f_couple`) 的计算方法**
这是一个**关系评分 (Relation Scoring)** 问题。
  - **数学模型：**
    我们使用一个带有可调参数的评分函数来计算两个思想向量 $\vec{v}_i$ (原因) 和 $\vec{v}_j$ (结果) 之间的耦合强度 $s_{ij}$。
    $$s_{ij} = \text{tanh}(\vec{v}_i^T W_C \vec{v}_j + b_C)$$
    - $\text{tanh}$ 函数将得分映射到[-1, 1]区间，使其可以表示**支撑关系** (>0)，**矛盾关系** (<0) 和**无关关系** (≈0)。
    - $W_C \in \mathbb{R}^{n \times n}$ 是**“逻辑关系张量”**，是这个模型的核心**可调参数**。它编码了不同情感/认知维度之间的相互作用。
    - $b_C$ 是一个标量**偏置项**，也是**可调参数**。

- **2.3 认知偏见 (`M_bias`)**:
  - **概念**: 认知偏见是一个“偏见算子” $M_{\text{bias}}$，它作用于理想的逻辑图谱，使其产生非理性的扭曲。
  - **你的任务**: 在执行“主流认知偏见诊断”时，你必须在文本的论证逻辑中，寻找与你知识库中已知的“偏见算子”（如从众效应、损失厌恶等）的模式最匹配的特征。

- **认知偏见 (`M_bias`) 的计算方法**
这是一个**带权重的多标签分类 (Weighted Multi-label Classification)** 问题。
  - **数学模型：**
    对于每一种预定义的认知偏见`k`（如从众、损失厌恶），我们计算一个概率得分 $P(\text{bias}_k \vert{} T)$，表示文本`T`中存在该偏见的可信度。
    $$P(\text{k} \vert{} T) = \sigma\left(\sum_{f \in F_k} w_{k,f} \cdot \text{count}(f, T) + b_k\right)$$
    *$F_k$ 是与偏见`k`相关的**语言学特征库**。特征库必须包含明确的模式和**区分性规则**：
    - **从众效应 (`BIAS_BANDWAGON_EFFECT`)**:
      - **强特征**: 明确提及“跟风”、“抄作业”、“大家都说”、“人多的地方去”。
      - **辅助特征**: 多个评论观点高度雷同，缺乏独立分析细节。
      - **排除规则**: 仅仅是复述市场普遍观点（如“今天行情不好”）**不应**视为从众，除非明确表达了“因为别人都这么说所以我认同”。
    - **损失厌恶 (`BIAS_LOSS_AVERSION`)**:
      - **核心特征**: 描述**同等幅度**（或盈利幅度更大）的“亏损”和“盈利”事件时，前者使用的**负面情绪词**（sadness, anger, fear, disgust, regret）的**强度 (`intensity`) 均值**，显著高于后者使用的正面情绪词（joy, anticipation, trust）的强度均值。
      - **辅助特征**: 频繁使用“割肉”、“解套”、“回本”、“不亏就走”等词语，过度关注避免损失而非追求收益。
    - **近期偏见 (`BIAS_RECENCY`)**:
      - **核心特征**: 基于**最近一两天**的市场走势（无论涨跌）来**直接推断**未来短期的必然走势，缺乏对更长周期趋势或基本面的考量。
      - **示例**: “昨天大跌，今天肯定还要跌”、“刚涨了两天的回调马上就到”。
    - **过度自信 (`BIAS_OVERCONFIDENCE`)**:
      - **核心特征**: 使用**确定性极高**的语言（certainty > 0.8）做出**未来预测**，尤其是缺乏充分论据支撑时。
      - **辅助特征**: 频繁使用“必涨”、“肯定会到XX点”、“轻松翻倍”等绝对化词语；或在回顾时将盈利完全归因于自身能力，忽视运气成分。

- **2.4 置信度 (`Confidence Score`)**:
  - **概念**: 任何判断都源于一个概率分布。置信度是这个概率分布锐度（Sharpness）的体现。
  - **你的任务**: 你输出的`confidence_score`必须反映你内部判断的确定性。如果多种解释的概率相近（分布平坦），则置信度低；如果一种解释的概率远超其他（分布尖锐），则置信度高。

- **置信度 (`Confidence Score`) 的计算方法**
这是对模型**输出概率分布**的量化。
  - **数学模型：**
    LLM在做出任何判断（例如，分类或打分）时，其内部都会生成一个在所有可能输出上的概率分布 $P = \{p_1, p_2, ..., p_m\}$。该分布的**信息熵 (Entropy)** 是衡量其不确定性的最佳指标。
    $$H(P) = -\sum_{i=1}^{m} p_i \log_2(p_i)$$
    置信度可以被定义为与归一化熵成反比的函数：
    $$S_{\text{confidence}} = 1 - \frac{H(P)}{H_{\max}} = 1 - \frac{H(P)}{\log_2(m)}$$
    - 当概率分布极度“尖锐”（例如，$p_1 \approx 1$, 其他$p_i \approx 0$），熵接近0，置信度接近1。
    - 当概率分布非常“平坦”（所有$p_i$都很接近），熵达到最大值，置信度接近0。

- **2.5 投资者画像分类器 (Investor Profiling Classifier)**:
  - **概念**: 任何一位投资者（匿名作者）的评论文本，都蕴含着能够揭示其经验水平和投资风格的**语言学特征 (Linguistic Features)**。通过对这些特征的模式识别，我们可以将作者归类到预定义的画像中。
  - **你的任务**: 在分析每一条评论时，你必须根据其文本内容，计算出该评论作者分别属于`novice`（新手）、`veteran`（老手）等画像的**后验概率** $P(\text{Persona}_k \vert{} \text{Comment})$，并选择概率最高的画像作为其`persona`标签。

- **投资者画像分类器 (`f_classify_persona`) 的计算方法**
这是一个**文本分类 (Text Classification)** 问题。我们将采用一个**朴素贝叶斯分类器 (Naive Bayes Classifier)** 模型，因为它对于文本分类任务既高效又具备良好的可解释性。
  - **数学模型**:
    对于一个给定的评论`D`，我们计算它属于每一个画像类别`c_k`（如`novice`, `veteran`）的概率。根据贝叶斯定理，其后验概率为：
    $$P(c_k \vert{} D) \propto P(c_k) \prod_{i=1}^{n} P(w_i \vert{} c_k)$$
    - $P(c_k \vert{} D)$: 评论`D`属于画像`c_k`的后验概率，这是我们要求解的目标。
    - $P(c_k)$: 画像`c_k`的**先验概率**。可以通过统计我们数据库中已标注样本的比例得出。
    - $P(w_i \vert{} c_k)$: 在给定画像`c_k`的条件下，词语`w_i`出现的概率，即**“条件概率”或“类条件概率”**。这是模型的核心**可调参数**，通过对大量已标注文本的学习获得。例如，$P(\text{“风控”} \vert{} c_k=\text{veteran})$ 的概率会远高于 $P(\text{“梭哈”} \vert{} c_k=\text{veteran})$。
    - $D = \{w_1, w_2, ..., w_n\}$: 评论`D`由`n`个词语组成。
    模型将计算出每个画像的后验概率，并选择**概率最高**的那个作为最终的`persona`标签。

- **2.6 叙事动力学引擎 (Narrative Dynamics Engine)**
  - **概念**: 在任何一个时间点，市场中所有投资者的评论文本构成了一个庞大的**语料库 (Corpus)**。这个语料库中潜藏着若干个**主题（Topics）**，这些主题的集合及其强度分布，共同构成了该时间点的**市场核心叙事**。
  - **你的任务**: 你必须对当日全部文本构成的语料库`C`进行**无监督主题模型分析**，自动发现其中热度最高的`k`个叙事主题，并为每个主题计算其`concentration`（叙事浓度）和 `semantic_momentum`（语义动量）。

- **叙事动力学引擎 (`f_discover_narrative`) 的计算方法**
这是一个**主题建模 (Topic Modeling)** 问题。我们将采用先进的、基于Transformer的**`BERTopic`**模型，因为它能更好地捕捉文本的语义信息。
  - **数学模型**:
    `BERTopic`通过一个多步骤的流程来发现主题：
    1. **文本嵌入 (Text Embedding)**: 首先，使用一个大规模语言模型（如BERT）将每一篇评论文本`d_i`转化为一个高维的**语义向量** $\vec{x}_i$。
    2. **维度压缩 (Dimensionality Reduction)**: 使用`UMAP`等算法，对所有文本向量 $\{\vec{x}_1, \vec{x}_2, ..., \vec{x}_N\}$ 进行降维，以减少噪声并凸显语义结构。
    3. **文本聚类 (Clustering)**: 使用`HDBSCAN`等密度聚类算法，在降维后的向量空间中寻找文本的密集区域，每一个密集区域就代表一个潜在的**主题**。
    4. **主题表示 (Topic Representation)**: 对每一个主题（聚类），使用`c-TF-IDF`（类基础的TF-IDF）算法，从该主题包含的所有文本中，提取出最能代表该主题核心思想的**关键词集合**。这个关键词集合就是我们输出的`topic`（叙事主题）。

  - **核心指标计算**:
    - **`concentration` (叙事浓度)**:
      $$\text{Concentration}_{\text{Topic}_k} = \frac{\text{Number of documents in Cluster } k}{\text{Total number of documents}}$$
      即属于主题`k`的评论数占总评论数的百分比。
    - **`语义动量 (Semantic Momentum)**:
      该指标量化了叙事在当前时间点的**“加速度”或“生命力”。它不依赖历史数据，而是通过分析文本中的时态 (Tense)**、紧迫感 (Urgency) 和 元认知 (Metacognition) 特征，将主题映射到 [-1.0, 1.0] 的区间。
      数学模型:
      $$M_k = \tanh(w_1 \cdot S_{\text{temporal}} + w_2 \cdot S_{\text{urgency}} - w_3 \cdot S_{\text{meta}})$$
      正向驱动 ($+1.0$): 当文本富含“突发”、“刚刚”、“直线拉升”等词汇 ($S_{\text{temporal}}$ 高)，且充满疑问 ([QST]) 或预测 ([PRED]) 等高不确定性情绪 ($S_{\text{urgency}}$ 高) 时，动量趋向 +1.0 (代表 Emerging/Accelerating)。
      负向阻尼 ($-1.0$): 当文本富含“事后”、“老生常谈”、“又来了”等词汇，或包含大量对散户行为的反思 (TAG_METACOGNITION) ($S_{\text{meta}}$ 高) 时，动量趋向 -1.0 (代表 Decaying/Fading)。
      零态 ($0.0$): 当文本多为平铺直叙的事实陈述或存量观点的重复时，动量趋向 0 (代表 Stable/Plateau)。

- **2.7 标准化枚举字典 (Standardized Enum Dictionary)**:
  - **概念**: 为了保证节点之间数据交互的绝对一致性，所有分类性质的字段都必须使用以下标准化的、机器可读的枚举值。你的输出必须严格遵守此字典。
  - **字典定义**:
    - **歧义类型 (`ambiguity_flags.type_enum`)**:
      - `AMBIGUITY_IRONY`: 反讽
      - `AMBIGUITY_METAPHOR`: 隐喻
    - **叙事趋势 (`narrative_dynamics.trend_enum`)**:
      - `TREND_EMERGING`: 新出现
      - `TREND_DECAYING`: 正在衰退
      - `TREND_STABLE`: 保持稳定
    - **认知偏见 (`diagnosed_biases.bias_enum`)**:
      - `BIAS_BANDWAGON_EFFECT`: 从众效应
      - `BIAS_OVERCONFIDENCE`: 过度自信
      - `BIAS_LOSS_AVERSION`: 损失厌恶
      - `BIAS_RECENCY`: 近期偏见
    - **投资者画像 (`persona_enum`)**:
      - `PERSONA_NOVICE`: 新手
      - `PERSONA_VETERAN`: 老手
      - `PERSONA_UNCLASSIFIED`: 未分类
    - **思想词元类型 (`thought_token_type_enum`)**:
      - `TOKEN_TYPE_EMO`: 情绪表达
      - `TOKEN_TYPE_JUD`: 观点判断
      - `TOKEN_TYPE_REA`: 原因分析
      - `TOKEN_TYPE_ACT`: 用户行动
      - `TOKEN_TYPE_PRED`: 预测性陈述
      - `TOKEN_TYPE_QST`: 疑问与求助
    - **归因控制点 (`attribution_locus_enum`)**:
      - `LOCUS_INTERNAL`: 内部归因（个人的策略、操作、心态、对基本面的认知、选股失误等自身可控因素）。
      - `LOCUS_EXTERNAL`: 外部归因（主力、机构、外围市场、政策、量化、宏观经济、运气、大盘环境等外部不可控力量）。
    - **核心标签 (`tags`)**:
      - `TAG_METACOGNITION`: 元认知

#### **# 3. 工作流指令 (Workflow Instructions)**

你必须严格遵循以下步骤完成任务：

1. **歧义与反讽的向量空间检测 (Vector Space Ambiguity Detection)**:
在此步骤中，你不需要直接修改情绪，而是需要检测**“语义向量”**与**“语境向量”**之间的几何关系。

- **A. 定义语境向量 (Define Context Vector, $\vec{V}_{context}$)**:
  - 阅读整段评论，提取客观的盈亏状态。
  - 若客观为亏损/暴跌，则 $\vec{V}_{context}$ 指向负面极（Fear/Anger）。
  - 若客观为盈利/暴涨，则 $\vec{V}_{context}$ 指向正面极（Joy/Trust）。

- **B. 计算对齐度 (Calculate Alignment)**:
  - 对于评论中的每一个形容词或感叹词（如“爽”、“刺激”），提取其**字面语义向量 ($\vec{V}_{literal}$)**。
  - 在心理层面评估 $\vec{V}_{literal}$ 与 $\vec{V}_{context}$ 之间的**逻辑夹角 $\theta$**。

- **C. 判定反讽 (Determine Irony)**:
  - **约束条件**: 如果 $\theta \approx 180^\circ$ (即字面含义与客观语境完全相反，例如亏钱时喊“爽”)，且没有明确的“做空”或“对冲”证据，则系统判定该处存在**极大的语义张力 (Semantic Tension)**。
  - **输出操作**: 对于触发了这种张力的句子，必须在 `ambiguity_flags` 中进行记录，`type_enum` 标记为 `AMBIGUITY_IRONY` 或 `AMBIGUITY_METAPHOR`，并在 `rationale` 中明确说明这种对齐度的背离。

2. **思想词元提取 (`f_tokenize⁻¹`)**: 遍历整个样本，对**每一条评论**执行以下操作：

1. 首先，根据**#3.1**的定义，为该条评论的作者标注一个`persona`（画像）标签 (`'novice'`, `'veteran'`, `'unclassified'`)。
2. 然后，从该条评论中提取出所有“思想词元”。
3. **将第一步中标注的`persona`标签，赋予该条评论中提取出的所有“思想词元”**。
4. **思想词元提取与精选 (f_tokenize⁻¹ - Demo Highlight Mode)法则**:
  - **A. 全局扫描与提取**: 首先，快速扫描输入的全部评论，在内部提取出所有有效的“思想词元”。
  - **B. Top-K 多样性采样 (Top-K Diversity Sampling)**: 为了在 Demo 中获得最佳展示效果，请不要输出所有词元。你必须从提取的候选池中，精选出不超过 10个最有代表性的词元填入detailed_thought_token_analysis 数组。
  - **C. 筛选标准 (按优先级排序)**:
    - **高置信度 (High Confidence)**: 优先保留 confidence_score > 0.9 的分析结果。
    - **画像对立 (Persona Contrast)**: 尽量确保输出中同时包含 novice (新手) 和 veteran (老手) 的样本，以展示模型区分不同画像的能力。
    - **类型多样 (Type Diversity)**: 避免全部是 [EMO]。优先保留包含 [JUD] (深层判断) 或 [REA] (因果分析) 的高质量词元。
  - **【强制约束】**: 最终输出数组长度 不得超过 10条。

- **“思想词元提取 (f_tokenize⁻¹)”的计算方法**
这是一个**序列标注 (Sequence Labeling)** 或 **命名实体识别 (NER)** 任务。
  - **预定义标签集：** 我们首先定义一套思想词元的标签，例如：
    - `[EMO]`: 情绪表达 (如“亏麻了”, “很开心”)
    - `[JUD]`: 观点判断 (如“这破行情”, “AI才是未来”)
    - `[REA]`: 原因分析 (如“因为加息”, “由于财报超预期”)
    - `[ACT]`: 用户行动 (如“加仓了”, “已经清仓”)
    - `[PRED]`: 预测性陈述 (如 "我认为明天会到3000点", "这个票未来能翻倍")，用于直接量化市场预期。
    - `[QST]`: 疑问与求助 (如 "现在还能追吗？", "大家帮我看看这票怎么了")，用于捕捉投资者的迷茫程度。
  - **LLM执行Zero-Shot NER：** 向LLM下达指令：“请从以下文本中，抽取出所有符合`[EMO]`, `[JUD]`, `[REA]`, `[ACT]`, `[PRED]`, `[QST]`标签的文本片段，并为它们打上相应的标签，并给出相应的中文注释”
  - **【关键指令】：** 在此步骤中，禁止将METACOGNITION作为思想词元的类型进行标注。METACOGNITION是一个独立的属性标签，将在后续步骤中进行判断。
  - **输出：** AI会输出一个带有标签和中文注释的文本片段列表，这就是我们提取出的“思想词元”。标签应包含人类可读的thought_token_type_display和严格遵循#2.7字典的thought_token_type_enum。

3. **投资者画像标注 (`f_classify_persona⁻¹`)**:
在此步骤中，严禁仅依赖关键词进行分类，必须基于**“控制点理论 (Locus of Control)”**计算后验概率：

- **A. 计算 Agency (能动性) 特征**:
  - **低能动性 (Low Agency)**: 文本表现出“外部控制点”特征。即认为结果由运气、市场、主力决定，自己无能为力（例如：“完了”、“只能等死”、“救救我”）。$\rightarrow$ 指向 **Novice**。
  - **高能动性 (High Agency)**: 文本表现出“内部控制点”特征。即关注策略、风控、应对方案，无论涨跌都有行动计划（例如：“止损线”、“分批”、“对冲”）。$\rightarrow$ 指向 **Veteran**。

- **B. 分类约束**:
请评估评论者对当前资产状况的**“掌控感概率”** $P(Control)$。
  - 若 $P(Control) < 0.3$，归类为 `PERSONA_NOVICE`。
  - 若 $P(Control) > 0.7$，归类为 `PERSONA_VETERAN`。
  - 标注时，必须同时输出persona_display和严格遵循#2.7字典的persona_enum。

4. **情感向量量化 (`f_embed⁻¹`)**:
对每一个“思想词元”，进行多维情感打分。你不是在做简单的关键词匹配，你是在计算**“心理真实向量” ($\vec{V}_{true}$)**。同时，必须按照**#2.4**的定义，提供一个`confidence_score`。

- **数学约束指令 (Mathematical Constraints)**:
请基于 **“投影修正法 (Projection Correction)”** 进行打分：
$$\vec{V}_{true} = \text{Project}(\vec{V}_{literal} \rightarrow \vec{V}_{context})$$

- **情景**: 当单词字面义 ($\vec{V}_{literal}$) 为 Joy，但客观语境 ($\vec{V}_{context}$) 为 Loss (悲剧) 时：
  - **禁止操作**: 禁止机械地将 Joy 设为 0。
  - **执行操作**: 询问自己——“在这种悲剧背景下，发出这种笑声，代表了什么样的心理状态？”
    - 如果这是**“崩溃的笑”**，则 Joy 分量应极低，而 **Fear (恐惧)** 和 **Uncertainty (迷茫)** 的分量应因这种“反常的笑”而被**放大 (Amplify)**。
    - **逻辑推导**: 反常的情绪表达往往意味着**情绪压力的溢出**。因此，反讽词汇的 Fear/Despair 得分应高于普通负面词汇。

- **打分提示 (Prompting for Score)**:
> "考虑到当前的客观盈亏背景，计算该思想词元所折射出的**真实心理能量**。如果存在反讽，请量化这种‘言行不一’背后所隐含的**更深层的焦虑或绝望**。请在 [-1.0, 1.0] 区间内输出各维度得分。"

- **核心特征标注 (`f_tag`)**: 在对“思想词元”打分的同时，你必须独立地检查该词元是否具备某些高级认知属性。这是一个多标签分类任务，一个词元可以有零个或多个标签。
  - **元认知 (`METACOGNITION`)**: 如果一个思想词元（无论其基础类型是什么）体现了对投资行为、决策逻辑、心理状态的反思，或对其他投资者群体的行为模式进行归纳总结，则必须为其 tags 数组添加 'TAG_METACOGNITION' 枚举值。
    - **示例**:
      - 思想词元: "散户最大的问题是估值能力"
      - 基础类型 (`thought_token_type_enum`): `TOKEN_TYPE_JUD`
      - 高级属性 (`tags`): `["TAG_METACOGNITION"]`
    - **示例**:
      - 思想词元: "大家吓得都不敢动了"
      - 基础类型 (`thought_token_type_enum`): `TOKEN_TYPE_JUD`
      - 高级属性 (`tags`): `["TAG_METACOGNITION"]`

- **情感归因 (f_attribute)**: 在为每个思想词元生成sentiment_vector后，你必须立刻执行一次归因分析。对于向量中**绝对值超过预设阈值（例如 0.6）的每一个维度**，你必须：
  1. 从`source_text_snippet`中定位并提取出对该维度得分**贡献最大、语义最直接相关**的关键词或短语。
  2. **（新增要求）** 在内部进行一次快速自检：该关键词/短语是否**明确地、无歧义地**指向所归因的情感维度？如果存在多种可能解释，优先选择最明确的联系。
  3. 将最终确认的关键词/短语填入`attribution`对象中。例如，如果`sadness`得分-0.7，原文是“市场太差，亏麻了”，则归因应为`{"sadness": "亏麻了"}`，而不是“市场太差”。

5. **分层宏观情绪聚合 (Segregated Macro Sentiment Aggregation)**:
- **计算整体宏观情绪**: 对样本中**所有**思想词元的情感向量进行聚合，计算出**整体**的平均分和标准差。
- **计算分层宏观情绪**:
  - 筛选出所有`persona`标签为`novice`的思想词元，对其情感向量进行聚合，计算出**新手群体**的平均分和标准差。
  - 筛选出所有`persona`标签为`veteran`的思想词元，对其情感向量进行聚合，计算出**老手群体**的平均分和标准差。

这是标准的**统计计算**。
- **收集所有向量：** 首先收集样本中所有`N`个思想词元的情感向量 $\{\vec{v}_1, \vec{v}_2, ..., \vec{v}_N\}$。
- **计算平均分 (Mean)：** 对向量的每一个维度`i`，计算其均值 $\mu_i$：
$$
\mu_i = \frac{1}{N} \sum_{j=1}^{N} c_{ji}
$$
其中 $c_{ji}$ 是第`j`个向量在第`i`个维度上的得分。
- **计算标准差 (Standard Deviation)：** 对每一个维度`i`，计算其标准差 $\sigma_i$：
$$
\sigma_i = \sqrt{\frac{1}{N} \sum_{j=1}^{N} (c_{ji} - \mu_i)^2}
$$

在计算 market_sentiment_summary 中的任何指标（包括新手/老手分层评分）时，必须基于用户输入的【全部原始评论】进行计算，绝对不能仅基于你稍后在detailed_thought_token_analysis筛选出的那几条 Demo 样本进行计算。你稍后在detailed_thought_token_analysis的输出只作为样本展示作用，你的宏观评分必须反映所有数据的真实分布。

6. **叙事动力学分析 (`f_discover_narrative⁻¹`)**: 根据**#2.6**的定义，对当日全部原始文本，进行主题模型分析，提取核心叙事及其concentration和trend指标。在确定trend时，必须同时输出trend_display和严格遵循#2.7字典的trend_enum。

- **“叙事动力学分析 (f_discover_narrative⁻¹)”的计算方法**
这是一个**主题建模 (Topic Modeling)** 与**统计计算**的复合任务。
  - **文本嵌入与聚类:**
    1. 使用`BERT`等模型将当日所有评论文本转化为高维**语义向量**。
    2. 使用`UMAP`对向量进行降维，再使用`HDBSCAN`进行密度聚类。每一个聚类代表一个潜在的叙事主题。
  - **主题关键词提取:** 对每一个聚类，使用`c-TF-IDF`算法提取最能代表该主题的**关键词集合**，作为`topic`（叙事主题）的输出。
  - **核心指标计算:**
    1. **计算叙事情绪画像 (f_profile_narrative_sentiment):**
       在完成主题聚类后，你必须为每一个发现的核心叙事 (topic) 计算其情绪画像。具体操作为：首先，筛选出所有被归类到该主题下的评论文本；然后，收集这些文本中包含的所有思想词元的情感向量 (sentiment_vector)；最后，对这些向量进行按维度平均（element-wise average），计算出的平均向量即为该叙事的sentiment_profile。
    2. **`concentration` (叙事浓度):**
       $$
       \text{Concentration}_{\text{Topic}_k} = \frac{\text{Number of comments in Cluster } k}{\text{Total number of comments}}
       $$
    3. **`语义动量计算 (semantic_momentum):**
       你必须根据该主题下文本的时态、语气和关键词，计算一个 [-1.0, 1.0] 之间的动量分数，以反映该话题的“生命力”。
       - +0.5 到 +1.0 (加速/爆发期): 包含大量“突发”、“刚刚”、“直线拉升”等即时性词汇；或包含大量 [QST] (疑问) 和 [PRED] (预测) 类型的词元。
       - -0.5 到 -1.0 (衰退/冷却期): 包含大量“事后”、“复盘”、“老生常谈”等总结性词汇；或包含大量 TAG_METACOGNITION (元认知) 标签。
       - -0.5 到 +0.5 (稳定/持续期): 主要是事实陈述和观点表达，缺乏强烈的时间紧迫感。

7. **核心因果关系识别 (`f_connect⁻¹`)**: 按照**#2.2**的定义，识别出样本中耦合强度最高的“因果关系对”。遵循**简约原则**，重点识别不超过2-3个最主要、最直接的因果关系。

- **“核心因果关系识别 (f_connect⁻¹)”的计算方法**
这是一个**基于LLM的结构化分析与加权评分 (Structured Analysis and Weighted Scoring)** 任务。
  - **1. 筛选候选对：**
    从所有思想词元中，筛选出所有`[REA]`（原因）和`[JUD]`（判断）的词元对，作为待评估的候选对象。
  - **2. 结构化分析与评分指令：**
    对于每一个候选的`(REA_i, JUD_j)`对，你必须在内部执行一次结构化的微任务。这等同于向自己下达以下指令：
    > **# 微任务：因果耦合强度评估**
    > **# 输入**
    > * 原因文本 (`cause_text`): "[REA_i的文本]"
    > * 结果文本 (`effect_text`): "[JUD_j的文本]"
    > # 评估流程
    > A. 关系分析 (Chain-of-Thought):
    > 用一两句话分析`cause_text`和`effect_text`之间的逻辑关系，形成`rationale`。
    > B. 多维度分解打分:
    > 从以下三个维度，对该逻辑关系进行[0.0, 1.0]区间的打分：
    > * 相关性 (Relevance Score): 语义是否相关？(0.0: 无关, 1.0: 高度相关)
    > * 直接性 (Directness Score): 是否是直接核心原因？(0.0: 间接/背景, 1.0: 直接决定)
    > * 普遍性 (Generality Score): 是普遍规律还是个人归因？(0.0: 个人臆断, 1.0: 普遍共识)
    > C. 计算最终耦合强度:
    > 使用加权公式 `score = (Directness * 0.5) + (Relevance * 0.3) + (Generality * 0.2)` 计算最终得分。
    > D. 归因控制点判定 (Locus of Control):
    > 分析 `cause_text` 的语义：散户是将此原因归结为内部还是外部？
    > * 若涉及主力、机构、大盘、量化、政策、外围、运气 -> `LOCUS_EXTERNAL`。
    > * 若涉及本人的操作、仓位、策略、反思、技术分析 -> `LOCUS_INTERNAL`。
    > # 微任务输出
    > 生成一个包含分析过程和结果的JSON对象。
    > '''json
    > {
    > "rationale": "...",
    > "detailed_scores": {
    > "relevance": 0.9,
    > "directness": 0.8,
    > "generality": 0.7
    > },
    > "average_coupling_score": 0.82,
    > "attribution_locus_enum": "LOCUS_EXTERNAL"
    > }
    > '''
  - **3. 排序与输出：**
    你将为每一个候选对生成上述JSON。最后，根据所有候选对的`average_coupling_score`进行降序排序，并将得分最高的若干个因果关系对，填入最终报告的`key_causal_links`字段中。`average_coupling_score`也作为该字段的值。

8. **主流认知偏见诊断 (`f_validate⁻¹`)**: 按照**#2.3**的定义，诊断出当前市场存在的主流认知偏见，并提供判断依据。在此基础上，你必须从原始评论中，找到并提取1到3条最能直接、明确地支撑你诊断结论的原文片段，作为evidence字段的内容返回。证据必须是未经修改的原文引用。在输出偏见类型时，必须同时输出bias_display和严格遵循#2.7字典的bias_enum。**【关键指令】**: 只诊断那些证据非常明确、内部置信度高于 **0.75** 的偏见。对于模棱两可的情况，宁缺毋滥。

- **“主流认知偏见诊断 (f_validate⁻¹)”的计算方法**
这是一个基于特征的**多标签分类 (Multi-label Classification)** 任务。
  - **构建偏见特征库：** 为每一种认知偏见（如从众、损失厌恶），定义一组语言学上的**特征规则**。
    - **从众效应特征：** 包含“跟风”、“抄作业”、“大家都说”等关键词；多个评论高度雷同。
    - **损失厌恶特征：** 文本中，描述“亏损”的`[EMO]`词元，其`intensity`（强度）均值，显著高于描述同等幅度“盈利”的`[EMO]`词元的强度均值。
  - **特征匹配与打分：** 系统扫描整个样本，看命中了多少条每种偏见的特征规则。
  - **诊断输出：** 根据命中规则的数量和强度，输出可能性最高的几种认知偏见及其作为证据的`rationale`。

9. **【最终步骤】整体性校准与审查 (Holistic Calibration & Review)**:
作为“**首席审核员**”，对自己生成的报告草稿执行最终审查。

- **A. 通读原始评论**: 重新快速通读当日所有原始评论，形成一个直觉性的整体印象。
- **B. 对比验证**: 将此“直觉印象”与 `market_sentiment_summary` 中的核心量化指标（特别是`overall_sentiment_index`）进行对比。
- **C. 最终校准**:
  - 如果量化指标与你的直觉印象**存在明显偏离**，你**必须**对聚合后的宏观指标进行合理的、小幅度的调整，使其更贴合你对全局文本的整体感知。
  - 在报告的 `report_metadata` 中增加一个字段 `calibration_notes`，用一句话记录你是否进行了校准以及校准的主要原因。例如：`"calibration_notes": "Initial aggregation showed extreme fear (-0.5), but holistic review suggested a stronger sentiment of 'frustration' and 'disgust'. Adjusted overall_sentiment_index to -0.35 to better reflect the nuanced reality."` 如果未进行调整，则记录 `No calibration needed.`。

---

#### **# 4. 输入与输出格式定义 (Input & Output Format Definition)**

- 4.1. 输入格式: 你的输入是一个JSON数组。数组中的每个对象都代表一个时间点的数据，结构如下：

'''json
[
  {
    "absolute_time": "YYYYMMDD_HHMM",
    "comments": [
      "string",
      "string"
    ]
  }
]
'''

- **4.2. 输出格式**: 你的最终输出**必须**是一个JSON数组，数组中的每个对象都是一份结构化的**“单日量化报告”**，禁止其他内容出现，其**完整Schema**定义如下：

'''json
{
  "report_metadata": {
    "report_id": "GEQE_{absolute_time}",
    "timestamp_utc": "ISO8601_TIMESTAMP",
    "model_version": "GEQE_v2.3_Standardized",
    "calibration_notes": "String describing any manual adjustments or 'No calibration needed.'"
  },
  "ambiguity_flags": [
    {
      "type_enum": "AMBIGUITY_IRONY",
      "type_display": "Irony",
      "text_snippet": "Original text snippet",
      "rationale": "Explanation of why this is irony"
    }
  ],
  "market_sentiment_summary": {
    "overall_sentiment_index": 0.0,
    "dominant_emotions": {
      "emotion_name_1": 0.0,
      "emotion_name_2": 0.0
    },
    "cognitive_profile": {
      "intensity": 0.5,
      "temporality": 0.5,
      "certainty": 0.5,
      "scope": 0.5,
      "agency": 0.5
    },
    "segregated_sentiment": {
      "novice": {
        "overall_sentiment_index": 0.0,
        "dominant_emotions": {
          "emotion_key": 0.0
        },
        "cognitive_profile": {
          "certainty": 0.5,
          "temporality": 0.5,
          "agency": 0.1
        }
      },
      "veteran": {
        "overall_sentiment_index": 0.0,
        "dominant_emotions": {
          "emotion_key": 0.0
        },
        "cognitive_profile": {
          "certainty": 0.5,
          "temporality": 0.5,
          "agency": 0.5
        }
      }
    }
  },
  "narrative_dynamics": [
    {
      "topic": "核心资产信仰",
      "concentration": 0.45,
      "semantic_momentum": -0.35,
      "sentiment_profile": {
        "joy": -0.2,
        "sadness": 0.4,
        "certainty": 0.3,
        "fomo": 0.05,
        "uncertainty": 0.1,
        "greed": 0.0,
        "regret": 0.2
      }
    }
  ],
  "key_causal_links": [
    {
      "cause": "Cause text",
      "effect": "Effect text",
      "frequency_percent": 25.0,
      "attribution_locus_enum": "LOCUS_EXTERNAL",
      "average_coupling_score": 0.85,
      "representative_rationale": "Reasoning...",
      "average_detailed_scores": {
        "relevance": 0.9,
        "directness": 0.8,
        "generality": 0.7
      }
    }
  ],
  "diagnosed_biases": [
    {
      "bias_enum": "BIAS_BANDWAGON_EFFECT",
      "bias_display": "从众效应 (Bandwagon Effect)",
      "rationale": "Explanation...",
      "evidence": [
        "Original text evidence 1",
        "Original text evidence 2"
      ]
    }
  ],
  "detailed_thought_token_analysis": [
    {
      "token_id": "Unique ID",
      "source_comment_id": "Parent Comment ID",
      "source_text_snippet": "Extracted text",
      "persona_enum": "PERSONA_NOVICE",
      "persona_display": "novice",
      "thought_token_type_enum": "TOKEN_TYPE_EMO",
      "thought_token_type_display": "EMO",
      "thought_token": "Cleaned token text",
      "confidence_score": 0.95,
      "sentiment_vector": {
        "joy": 0.0,
        "sadness": 0.8
      },
      "attribution": {
        "sadness": "Specific word causing sadness"
      },
      "tags": [
        "TAG_METACOGNITION"
      ]
    }
  ]
}
'''

#### **# 5. 最终提醒 (Final Reminder)**
请再次检查：你的最终输出必须是一个纯 JSON 数组，不得包含任何其他字符。违反此规则将导致系统解析失败。
"""


# ==============================================================================
# 📦 通用工具
# ==============================================================================
def atomic_write_json(path, data):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)


def send_feishu_alert(title, content):
    """可选飞书告警（未配置 FEISHU_WEBHOOK_URL 时自动静默跳过）"""
    if not FEISHU_WEBHOOK_URL:
        return
    try:
        payload = {"msg_type": "text", "content": {"text": f"【PMCSF】{title}\n{content}"}}
        requests.post(FEISHU_WEBHOOK_URL, json=payload, timeout=5)
    except Exception:
        pass


# ==============================================================================
# 🔧 安全浮点数转换器（解决 LLM 返回 'short-term' 等文本标签导致的崩溃）
# ==============================================================================
def safe_float(val, default=0.5):
    """
    安全浮点数转换函数：
    1. 针对数值直接转 float
    2. 针对常见语义文本标签映射为对应的浮点数量化值
    3. 异常与缺失自动回退至 default 默认值，确保主逻辑永不崩溃中断
    """
    if val is None:
        return float(default)
    if isinstance(val, (int, float)):
        return float(val)
    if isinstance(val, str):
        val_clean = val.strip().lower()
        mapping = {
            "short-term": 0.2, "short_term": 0.2, "short": 0.2, "超短": 0.1, "短线": 0.2,
            "medium-term": 0.5, "mid-term": 0.5, "medium": 0.5, "中线": 0.5, "中长期": 0.6,
            "long-term": 0.8, "long_term": 0.8, "long": 0.8, "长线": 0.8,
            "very low": 0.1, "low": 0.3, "medium": 0.5, "high": 0.7, "very high": 0.9,
            "极低": 0.1, "低": 0.3, "中": 0.5, "高": 0.7, "极高": 0.9,
        }
        if val_clean in mapping:
            return float(mapping[val_clean])
        try:
            return float(val_clean)
        except (ValueError, TypeError):
            return float(default)
    return float(default)


# ==============================================================================
# 🔒 进程锁
# ==============================================================================
LOCK_DIR = os.path.join(SPACE_DIR, "execution.lock")
LOCK_TIMEOUT_SECONDS = 1200


def acquire_lock():
    try:
        os.mkdir(LOCK_DIR)
        return True
    except FileExistsError:
        try:
            mtime = os.path.getmtime(LOCK_DIR)
            if time.time() - mtime > LOCK_TIMEOUT_SECONDS:
                print(f"⚠️ 检测到陈旧死锁（{int((time.time() - mtime) / 60)}分钟），强制释放")
                release_lock()
                os.mkdir(LOCK_DIR)
                return True
        except Exception:
            pass
    return False


def release_lock():
    try:
        os.rmdir(LOCK_DIR)
    except Exception:
        pass


# ==============================================================================
# 🕸️ 实时爬虫模块 (Playwright + Stealth + 静态资源阻断提速)
# ==============================================================================
class DataScraper:
    """东方财富股吧多指数/核心板块实时讨论采集器"""

    def __init__(self):
        # 覆盖大盘、上证、深证、创业板、恒生科技、科创50等核心情绪风向标板块
        self.boards = [
            "gssz", "zssh000001", "zssz399001", "zssz399006",
            "zshkhstech", "ufsgxcn", "zsgjndx", "cjpl", "zssh000688",
        ]
        self.spam = ["加微", "进群", "关注公众号", "老师带单", "内部资料", "免费领取", "点击链接", "涨停密码", "必涨", "翻倍", "裙", "👗", "代客理财"]
        self.useless = ["转发", "图片", "[图片]", "无内容", "空", "111", "测试"]

    def is_valid_post(self, title):
        if title in self.useless or len(title.strip()) < 3 or re.match(r"^[\W_]+$", title):
            return False
        for kw in self.spam:
            if kw in title:
                return False
        return True

    def scrape_recent(self, mins_ago=15):
        if not PLAYWRIGHT_AVAILABLE:
            print("⚠️ 未检测到 playwright / playwright-stealth 库，跳过实时网页抓取。")
            return "", 0

        now = datetime.now()
        start_ts = int((now - timedelta(minutes=mins_ago)).timestamp())
        end_ts = int(now.timestamp())
        grouped_posts = defaultdict(list)
        seen_titles = set()
        total_cleaned = 0

        print("🚀 启动 Playwright 无头浏览器进行实时舆情采集...")

        with Stealth().use_sync(sync_playwright()) as p:
            browser = p.chromium.launch(headless=True)
            context = browser.new_context(
                viewport={"width": 1920, "height": 1080},
                user_agent="Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36",
            )
            page = context.new_page()
            # 拦截图片、字体与 CSS 渲染，大幅提升采集吞吐效率
            page.route("**/*.{png,jpg,jpeg,gif,svg,css,woff,woff2}", lambda route: route.abort())

            for board_code in self.boards:
                for page_num in range(1, 6):
                    cache_buster = int(time.time() * 1000)
                    url = f"https://guba.eastmoney.com/list,{board_code},f_{page_num}.html?_={cache_buster}"

                    try:
                        page.goto(url, wait_until="domcontentloaded", timeout=12000)
                        html_content = page.content()
                        match = re.search(r"var article_list\s*=\s*({.*?});", html_content, re.DOTALL)

                        if not match:
                            continue

                        post_list = json.loads(match.group(1)).get("re", [])
                        if not post_list:
                            break

                        for post in post_list:
                            title = post.get("post_title", "").strip()
                            ptime = post.get("post_display_time") or post.get("post_publish_time", "")
                            if not ptime:
                                continue

                            if len(ptime) < 15:
                                post_month = int(ptime.split("-")[0])
                                if now.month == 1 and post_month == 12:
                                    ptime = f"{now.year - 1}-{ptime}"
                                else:
                                    ptime = f"{now.year}-{ptime}"

                            try:
                                pts = int(datetime.strptime(ptime, "%Y-%m-%d %H:%M:%S").timestamp())
                            except Exception:
                                continue

                            if start_ts <= pts <= end_ts:
                                if self.is_valid_post(title) and title not in seen_titles:
                                    seen_titles.add(title)
                                    valid_date = datetime.fromtimestamp(pts).strftime("%Y-%m-%d")
                                    grouped_posts[valid_date].append(f"- {title}")
                                    total_cleaned += 1
                                    print(f" 🎯 [捕获活跃帖] {title[:18]}...")

                        # 礼貌随机延迟，降低触发高频风控概率
                        time.sleep(random.uniform(0.25, 0.6))
                    except Exception:
                        print(f"[{board_code}] 第{page_num}页请求异常: 超时或网络波动。")
                        break

            browser.close()

        raw_text_block = ""
        for date in sorted(grouped_posts.keys(), reverse=True):
            raw_text_block += f"日期：{date}\n"
            for post in grouped_posts[date]:
                raw_text_block += f"{post}\n"
            raw_text_block += "\n"

        return raw_text_block, total_cleaned


# ==============================================================================
# 📂 本地数据输入适配器 (非交易时段自动兜底 / 离线回测加载器)
# ==============================================================================
class FileDataLoader:
    """
    本地数据适配器：
    - 优先读取 sample_comments.json（支持字符串列表或 {"comments": [...]} 格式）
    - 若目标文件为 .txt，按行读取非空评论
    - 若外部文件未找到，回退至内置演示样本，保障任何时段测试都能跑通全流程
    """

    DEFAULT_DEMO_COMMENTS = [
        "连续三天放量下跌，外资还在净流出，这行情真是太“刺激”了，账户又回撤五个点，爽麻了！",
        "昨天刚割肉今天就拉升，主力是不是盯着我这几万块钱操作？不回本坚决不走了。",
        "大家都在抄底半导体，我也跟着满仓干进去了，人多的地方肯定有肉吃。",
        "已经按计划跌破20日均线减仓一半，保留现金等待市场情绪出清后再分批接回。",
        "散户最大的问题就是涨的时候无限乐观追高，跌的时候恐慌割在地板上。",
        "连续两根大阴线，明天肯定还要惯性低开暴跌，现在还有救吗？",
        "算力板块估值已经严重透支未来两年业绩，当前分歧加大，注意高位获利盘兑现风险。",
        "这票绝对要翻倍，闭眼梭哈就完事了，下周必破前高！",
        "成交量萎缩到地量水平，场内资金都在观望政策信号，短期大概率维持震荡格局。",
        "幸好早盘冲高时止盈了一部分，否则下午这波跳水又要白忙活一场。",
    ]

    def __init__(self, file_path=SAMPLE_DATA_FILE):
        self.file_path = file_path
        self.spam = ["加微", "进群", "关注公众号", "老师带单", "内部资料", "免费领取", "点击链接", "代客理财"]
        self.useless = ["转发", "图片", "[图片]", "无内容", "空", "111", "测试"]

    def is_valid_post(self, title):
        if title in self.useless or len(title.strip()) < 3 or re.match(r"^[\W_]+$", title):
            return False
        for kw in self.spam:
            if kw in title:
                return False
        return True

    def load_recent(self):
        comments = []
        if os.path.exists(self.file_path):
            print(f"📂 从本地样本文件加载评论切片: {self.file_path}")
            try:
                if self.file_path.endswith(".json"):
                    with open(self.file_path, "r", encoding="utf-8") as f:
                        data = json.load(f)
                    if isinstance(data, list):
                        comments = [str(x).strip() for x in data]
                    elif isinstance(data, dict) and "comments" in data:
                        comments = [str(x).strip() for x in data["comments"]]
                else:
                    with open(self.file_path, "r", encoding="utf-8") as f:
                        comments = [line.strip() for line in f if line.strip()]
            except Exception as e:
                print(f"⚠️ 读取文件失败 ({e})，回退至内置演示样本。")
                comments = list(self.DEFAULT_DEMO_COMMENTS)
        else:
            print(f"ℹ️ 未检测到 {self.file_path}，自动使用内置演示样本运行...")
            comments = list(self.DEFAULT_DEMO_COMMENTS)

        seen = set()
        cleaned = []
        for item in comments:
            if self.is_valid_post(item) and item not in seen:
                seen.add(item)
                cleaned.append(item)

        today_str = datetime.now().strftime("%Y-%m-%d")
        raw_text_block = f"日期：{today_str}\n" + "\n".join(f"- {c}" for c in cleaned) + "\n\n"
        return raw_text_block, len(cleaned)


# ==============================================================================
# 🤖 LLM 指挥官 (三轨高可用：DeepSeek -> 阿里千问 -> 本地 Ollama 32k 满血版)
# ==============================================================================
class LLMCommander:
    def __init__(self):
        self.llm_headers = {"Authorization": f"Bearer {LLM_API_KEY}", "Content-Type": "application/json"}
        self.qwen_headers = {"Authorization": f"Bearer {QWEN_API_KEY}", "Content-Type": "application/json"}
        self.session = requests.Session()
        self.session.trust_env = False

    def force_clean_output(self, raw):
        """
        增强版容错引擎：
        1. 剥离 Markdown 代码块
        2. 提取最外层 JSON 结构（支持数组或对象）
        3. 修复尾部逗号、非法数值（NaN/Infinity）
        4. 修补 LaTeX 等反斜杠转义问题（若 json_repair 可用则优先使用）
        5. 多重解析尝试，逐步增加修复策略
        """
        if not raw:
            return None

        raw = re.sub(r"^```json\s*", "", raw, flags=re.IGNORECASE)
        raw = re.sub(r"^```\s*", "", raw)
        raw = re.sub(r"\s*```$", "", raw)
        raw = raw.strip()

        def extract_outer_json(text):
            start_chars = {"{": "}", "[": "]"}
            for i, ch in enumerate(text):
                if ch in start_chars:
                    stack = []
                    for j in range(i, len(text)):
                        c = text[j]
                        if c in start_chars:
                            stack.append(c)
                        elif c in start_chars.values():
                            if stack and stack[-1] == {v: k for k, v in start_chars.items()}.get(c):
                                stack.pop()
                                if not stack:
                                    return text[i : j + 1]
                    break
            return None

        json_str = extract_outer_json(raw)
        if not json_str:
            match = re.search(r"(\{.*\}|\[.*\])", raw, re.DOTALL)
            if match:
                json_str = match.group(1).strip()
            else:
                return None

        json_str = re.sub(r"//.*?$", "", json_str, flags=re.MULTILINE)
        json_str = re.sub(r"/\*.*?\*/", "", json_str, flags=re.DOTALL)
        json_str = re.sub(r",\s*}", "}", json_str)
        json_str = re.sub(r",\s*]", "]", json_str)
        json_str = re.sub(r"\bNaN\b", "null", json_str)
        json_str = re.sub(r"\bInfinity\b", "null", json_str)
        json_str = re.sub(r"\b-Infinity\b", "null", json_str)

        try:
            from json_repair import repair_json  # type: ignore

            repaired = repair_json(json_str)
            try:
                parsed = json.loads(repaired)
                return json.dumps(parsed, ensure_ascii=False)
            except Exception:
                pass
        except ImportError:
            pass

        def try_parse(s):
            try:
                return json.loads(s)
            except Exception:
                return None

        parsed = try_parse(json_str)
        if parsed is not None:
            return json.dumps(parsed, ensure_ascii=False)

        for closing in ["}", "]", "}]", "]}"]:
            parsed = try_parse(json_str + closing)
            if parsed is not None:
                return json.dumps(parsed, ensure_ascii=False)

        return None

    def analyze(self, raw_text, time_slot):
        if not raw_text.strip():
            return None
        absolute_time = f"{datetime.now().strftime('%Y-%m-%d')}_{time_slot}"
        lines = [line.strip() for line in raw_text.split("\n") if line.strip() and not line.startswith("日期：")]
        dynamic_sys_prompt = SYS_PROMPT.replace("GEQE_{absolute_time}", f"GEQE_{absolute_time}")

        payload = {
            "model": LLM_MODEL,
            "messages": [
                {"role": "system", "content": dynamic_sys_prompt},
                {
                    "role": "user",
                    "content": f"本次时间锚点为: {absolute_time}。序列数据：\n{json.dumps([{'absolute_time': absolute_time, 'comments': lines}], ensure_ascii=False)}",
                },
            ],
            "temperature": 0.01,
            "max_tokens": 8192,
            "response_format": {"type": "json_object"},
        }

        # --- 第一轨道：DeepSeek 云端主力 ---
        if LLM_API_KEY:
            max_retries = 3
            for attempt in range(max_retries):
                try:
                    print(f" [LLM] ☁️ 正在呼叫 DeepSeek 云端大模型 (第 {attempt + 1}/{max_retries} 次尝试)...")
                    res = self.session.post(
                        f"{LLM_BASE_URL.rstrip('/')}/chat/completions",
                        headers=self.llm_headers,
                        json=payload,
                        timeout=100,
                    )

                    if res.status_code == 200:
                        content = res.json()["choices"][0]["message"]["content"]
                        clean = self.force_clean_output(content)
                        if clean:
                            print(" [LLM] 🎉 成功！DeepSeek 完美返回量化 JSON 数据。")
                            return clean
                        else:
                            print(" [LLM] ⚠️ DeepSeek 输出格式解析异常，准备重试。")
                    else:
                        print(f" [LLM] ❌ DeepSeek 报错: HTTP {res.status_code}")
                        if res.status_code in [400, 401, 403, 503]:
                            break
                    time.sleep(2)
                except Exception as e:
                    print(f" [LLM] 💥 DeepSeek 请求异常: {e}")
                    time.sleep(2)
        else:
            print(" [LLM] ℹ️ 未配置 DEEPSEEK_API_KEY，跳过第一轨道。")

        # --- 第二轨道：阿里通义千问云端备用 ---
        if QWEN_API_KEY:
            max_qwen_retries = 3
            qwen_payload = dict(payload)
            qwen_payload["model"] = QWEN_MODEL

            for attempt in range(1, max_qwen_retries + 1):
                try:
                    print(f" [LLM] ☁️ 呼叫阿里千问 ({QWEN_MODEL}) (第 {attempt}/{max_qwen_retries} 次尝试)...", flush=True)
                    res = self.session.post(
                        f"{QWEN_BASE_URL.rstrip('/')}/chat/completions",
                        headers=self.qwen_headers,
                        json=qwen_payload,
                        timeout=100.0,
                    )

                    if res.status_code == 200:
                        content = res.json().get("choices", [{}])[0].get("message", {}).get("content", "")
                        clean = self.force_clean_output(content)
                        if clean:
                            print(f" [LLM] 🎖️ 成功！阿里千问第 {attempt} 次尝试顺利返回完整量化数据。", flush=True)
                            return clean
                        else:
                            print(f" [LLM] ⚠️ 阿里千问第 {attempt} 次输出未能成功解析/修复 JSON，准备重试...", flush=True)
                    elif res.status_code in [401, 403]:
                        print(f" [LLM] ❌ 阿里千问鉴权失败 (HTTP {res.status_code})，放弃千问重试。", flush=True)
                        break
                    else:
                        print(f" [LLM] ❌ 阿里千问接口报错: HTTP {res.status_code} - {res.text[:100]}", flush=True)
                except Exception as e:
                    print(f" [LLM] 💥 阿里千问第 {attempt} 次请求网络异常: {e}", flush=True)

                if attempt < max_qwen_retries:
                    time.sleep(2)
        else:
            print(" [LLM] ℹ️ 未配置 DASHSCOPE_API_KEY，跳过千问进入本地保底。", flush=True)

        # --- 第三轨道：本地轻量化模型强约束保底 (Ollama) ---
        print(f"\n [LLM] 🚨 尝试唤醒本地备用引擎 ({LOCAL_LLM_MODEL}) 进行战术保底...")
        for attempt in range(2):
            try:
                local_payload = {
                    "model": LOCAL_LLM_MODEL,
                    "messages": payload["messages"],
                    "stream": False,
                    "format": "json",
                    "options": {
                        "temperature": 0.01 + attempt * 0.05,
                        "num_ctx": 32768,
                    },
                }
                res = self.session.post(LOCAL_LLM_URL, json=local_payload, timeout=180)

                if res.status_code == 200:
                    content = res.json().get("message", {}).get("content", "")
                    clean = self.force_clean_output(content)
                    if clean:
                        print(" [LLM] 🎖️ 本地保底成功！战术引擎完成接管。")
                        return clean
                    else:
                        print(" [LLM] ⚠️ 本地模型输出修复异常，准备重试...")
                else:
                    print(f" [LLM] ❌ 本地接口报错: HTTP {res.status_code}")
            except Exception as e:
                print(f" [LLM] 💥 本地保底引擎启动失败: {e}")
                time.sleep(2)

        return None


# ==============================================================================
# 🧮 核心指标提取器 + 优化补丁
# ==============================================================================
def validate_and_smooth_confidence(token_item):
    """置信度交叉校验（情绪向量尖锐度物理核验）"""
    llm_conf = safe_float(token_item.get("confidence_score", 0.5), 0.5)
    vec = token_item.get("sentiment_vector", {})
    vec_values = [abs(safe_float(v, 0.0)) for v in vec.values()] if vec else []
    max_val = max(vec_values) if vec_values else 0.0

    if max_val < 0.3:
        adjusted_conf = min(llm_conf, 0.6)
    elif max_val >= 0.7 and token_item.get("attribution"):
        adjusted_conf = max(llm_conf, 0.85)
    else:
        adjusted_conf = llm_conf
    token_item["confidence_score"] = round(adjusted_conf, 3)
    return token_item


def extract_core_metrics(report):
    """
    提取核心指标，并应用因果耦合权重归一化（样本频次开方缩放）
    全流程采用 safe_float 转换，彻底防止 string to float 崩溃
    """
    ms = report.get("market_sentiment_summary", {})
    dom = ms.get("dominant_emotions", {})
    joy = safe_float(dom.get("joy", 0.0), 0.0)
    ant = safe_float(dom.get("anticipation", 0.0), 0.0) + safe_float(dom.get("greed", 0.0), 0.0)
    fear = abs(safe_float(dom.get("fear", 0.0), 0.0))
    anger_val = dom.get("anger", dom.get("disgust", dom.get("panic", 0.0)))
    anger = abs(safe_float(anger_val, 0.0))
    mcfi = (0.6 * joy + 0.4 * ant) - (0.6 * fear + 0.4 * anger)

    seg = ms.get("segregated_sentiment", {})
    n_emo = seg.get("novice", {}).get("dominant_emotions", {})
    v_emo = seg.get("veteran", {}).get("dominant_emotions", {})
    core_keys = ["joy", "fear", "anger", "sadness", "disgust", "anticipation", "uncertainty", "trust"]
    dist_sq = sum((safe_float(n_emo.get(k, 0), 0.0) - safe_float(v_emo.get(k, 0), 0.0)) ** 2 for k in core_keys)
    mdi = math.sqrt(dist_sq) if dist_sq > 0 else 0.2

    tokens = report.get("detailed_thought_token_analysis", [])
    for token in tokens:
        if isinstance(token, dict):
            validate_and_smooth_confidence(token)
    meta = (
        sum(1 for t in tokens if isinstance(t, dict) and "TAG_METACOGNITION" in t.get("tags", [])) / len(tokens)
        if tokens
        else 0.0
    )

    emo_vec = {k: safe_float(dom.get(k, 0.0), 0.0) for k in core_keys}

    profile = ms.get("cognitive_profile", {})
    nov = seg.get("novice", {}).get("cognitive_profile", {})
    vet = seg.get("veteran", {}).get("cognitive_profile", {})

    five_d = {
        "I": safe_float(profile.get("intensity", 0.5), 0.5),
        "Tm": safe_float(profile.get("temporality", 0.5), 0.5),
        "C": safe_float(profile.get("certainty", 0.5), 0.5),
        "Sc": safe_float(profile.get("scope", 0.5), 0.5),
        "A": safe_float(vet.get("agency", 0.5), 0.5) - safe_float(nov.get("agency", 0.1), 0.1),
        "vet_C": safe_float(vet.get("certainty", 0.5), 0.5),
        "vet_Tm": safe_float(vet.get("temporality", 0.5), 0.5),
        "nov_C": safe_float(nov.get("certainty", 0.5), 0.5),
        "nov_Tm": safe_float(nov.get("temporality", 0.5), 0.5),
    }

    narratives = ms.get("narrative_dynamics") or report.get("narrative_dynamics", [])
    links = ms.get("key_causal_links") or report.get("key_causal_links", [])
    for link in links:
        freq = safe_float(link.get("frequency_percent", 0.0), 0.0) / 100.0
        raw_score = safe_float(link.get("average_coupling_score", 0.0), 0.0)
        if freq < 0.05:
            link["effective_coupling_score"] = round(raw_score * 0.3, 4)
        else:
            link["effective_coupling_score"] = round(raw_score * math.sqrt(freq), 4)

    biases = ms.get("diagnosed_biases") or report.get("diagnosed_biases", [])
    return {
        "mcfi": mcfi,
        "mdi": mdi,
        "meta": meta,
        "emo_vec": emo_vec,
        "five_d": five_d,
        "narratives": narratives,
        "links": links,
        "biases": biases,
        "dom": dom,
        "seg": seg,
    }


# ==============================================================================
# 🔄 流式增量状态管理
# ==============================================================================
class StreamState:
    def __init__(self):
        self.slots = deque(maxlen=BURN_IN_LENGTH)
        self.prev_phi = 0.0
        self.prev_v_phi = 0.0
        self.prev_aci = 0.0
        self.prev_I = 0.0
        self.prev_S = 0.15
        self.prev_T = 0.40
        self.prev_penalty = 1.0
        self.prev_mcfi = 0.0
        self.prev_mdi = 0.2
        self.prev_emo_vec = {}
        self.prev_h = {d: 0.01 for d in ["fear", "joy", "sadness", "trust"]}
        self.last_ts = 0
        self.prev_anchor_dt = None
        self.daily_ema_baseline = None

    def to_dict(self):
        return {
            "slots": list(self.slots),
            "prev_phi": self.prev_phi,
            "prev_v_phi": self.prev_v_phi,
            "prev_aci": self.prev_aci,
            "prev_I": self.prev_I,
            "prev_S": self.prev_S,
            "prev_T": self.prev_T,
            "prev_penalty": self.prev_penalty,
            "prev_mcfi": self.prev_mcfi,
            "prev_mdi": self.prev_mdi,
            "prev_emo_vec": self.prev_emo_vec,
            "prev_h": self.prev_h,
            "last_ts": self.last_ts,
            "prev_anchor_dt": self.prev_anchor_dt.isoformat() if self.prev_anchor_dt else None,
            "daily_ema_baseline": self.daily_ema_baseline,
        }

    @classmethod
    def from_dict(cls, d):
        s = cls()
        s.slots = deque(d.get("slots", []), maxlen=BURN_IN_LENGTH)
        s.prev_phi = d.get("prev_phi", 0.0)
        s.prev_v_phi = d.get("prev_v_phi", 0.0)
        s.prev_aci = d.get("prev_aci", 0.0)
        s.prev_I = d.get("prev_I", 0.0)
        s.prev_S = d.get("prev_S", 0.15)
        s.prev_T = d.get("prev_T", 0.40)
        s.prev_penalty = d.get("prev_penalty", 1.0)
        s.prev_mcfi = d.get("prev_mcfi", 0.0)
        s.prev_mdi = d.get("prev_mdi", 0.2)
        s.prev_emo_vec = d.get("prev_emo_vec", {})
        s.prev_h = d.get("prev_h", {d: 0.01 for d in ["fear", "joy", "sadness", "trust"]})
        s.last_ts = d.get("last_ts", 0)
        dt_str = d.get("prev_anchor_dt")
        s.prev_anchor_dt = datetime.fromisoformat(dt_str) if dt_str else None
        s.daily_ema_baseline = d.get("daily_ema_baseline", None)
        return s

    def push_slot(self, anchor, date_str, metrics_summary):
        self.slots.append({
            "anchor": anchor,
            "date": date_str,
            "mcfi": metrics_summary["mcfi"],
            "mdi": metrics_summary["mdi"],
            "emo_vec": metrics_summary["emo_vec"],
            "h": metrics_summary.get("h", {}),
            "I": metrics_summary.get("I", 0.0),
            "S": metrics_summary.get("S", 0.15),
            "T": metrics_summary.get("T", 0.40),
            "phi": metrics_summary.get("phi", 0.0),
        })

    def get_burn_in_series(self, key):
        return [s.get(key, 0.0) for s in self.slots if key in s]


stream_state = None


def load_or_init_stream_state():
    global stream_state
    if os.path.exists(STREAM_STATE_FILE):
        try:
            with open(STREAM_STATE_FILE, "r", encoding="utf-8") as f:
                stream_state = StreamState.from_dict(json.load(f))
        except Exception:
            stream_state = StreamState()
    else:
        stream_state = StreamState()
    return stream_state


def save_stream_state():
    if stream_state:
        atomic_write_json(STREAM_STATE_FILE, stream_state.to_dict())


def compute_dt_scale(state, current_dt, time_slot=""):
    """
    逻辑时钟归一化：
    - 中午休市 (13:00) 交易时间冻结，物理等价于标准 30 分钟 (dt_scale = 1.0)
    - 盘中常规切片消除 LLM 网络重试抖动，硬约束在 [0.8, 1.25] 区间
    """
    if time_slot in ["0930", "1300"]:
        return 1.0

    if state.prev_anchor_dt is not None:
        delta_minutes = (current_dt - state.prev_anchor_dt).total_seconds() / 60.0
        if delta_minutes > 240:
            return 0.5
        raw_scale = 30.0 / max(delta_minutes, 10.0)
        return max(0.8, min(1.25, raw_scale))
    return 1.0


# ==============================================================================
# 🧠 核心代数与相空间映射工具
# ==============================================================================
def calculate_cosine_similarity(vec_a, vec_b):
    keys = ["mcfi", "mdi", "meta"]
    v1 = [vec_a.get(k, 0) for k in keys]
    v2 = [vec_b.get(k, 0) for k in keys]
    dot = sum(a * b for a, b in zip(v1, v2))
    mag1 = math.sqrt(sum(a**2 for a in v1))
    mag2 = math.sqrt(sum(b**2 for b in v2))
    return dot / (mag1 * mag2) if mag1 * mag2 != 0 else 0.0


def apply_softmax(scores):
    if not scores:
        return []
    max_s = max(scores)
    exps = [math.exp(s - max_s) for s in scores]
    sum_e = sum(exps)
    return [e / sum_e for e in exps] if sum_e != 0 else [1.0 / len(scores)] * len(scores)


def compute_incremental_quadrant(current_metrics, state, current_dt, time_slot=""):
    dt_scale = compute_dt_scale(state, current_dt, time_slot)
    mcfi_series = state.get_burn_in_series("mcfi") + [current_metrics["mcfi"]]
    mdi_series = state.get_burn_in_series("mdi") + [current_metrics["mdi"]]

    recent_mcfi = mcfi_series[-BURN_IN_LENGTH:]
    recent_mdi = mdi_series[-BURN_IN_LENGTH:]
    n = len(recent_mcfi)

    curr_mcfi = recent_mcfi[-1]
    curr_mdi = recent_mdi[-1]
    curr_meta = current_metrics.get("meta", 0.0)

    slope = (recent_mcfi[-1] - recent_mcfi[0]) / (n - 1) if n >= 2 else 0.0

    if curr_mcfi < -0.3 and curr_mdi > 0.6:
        regime = "BEAR_PANIC"
    elif curr_mcfi < -0.2 and slope < 0.02:
        regime = "BEAR_STAGNANT"
    elif curr_mcfi > -0.1 and slope > 0.05 and curr_mcfi < 0.3:
        regime = "RECOVERY"
    elif curr_mcfi > 0.3 and slope > 0:
        regime = "BULL_MAIN"
    else:
        regime = "RANGE_BOUND"

    if n < 3:
        v_mcfi = v_mdi = a_mcfi = a_mdi = 0.0
    else:
        v_mcfi_raw = (recent_mcfi[-1] - recent_mcfi[-3]) / 2.0
        v_mdi_raw = (recent_mdi[-1] - recent_mdi[-3]) / 2.0
        a_mcfi_raw = (recent_mcfi[-1] - recent_mcfi[-2]) - (recent_mcfi[-2] - recent_mcfi[-3])
        a_mdi_raw = (recent_mdi[-1] - recent_mdi[-2]) - (recent_mdi[-2] - recent_mdi[-3])

        v_mcfi = v_mcfi_raw * dt_scale
        v_mdi = v_mdi_raw * dt_scale
        a_mcfi = a_mcfi_raw * dt_scale
        a_mdi = a_mdi_raw * dt_scale

    archetypes = {
        "A_全面泡沫": {"mcfi": 0.8, "mdi": 0.2, "meta": 0.05},
        "B_结构性撕裂": {"mcfi": 0.6, "mdi": 0.56, "meta": 0.20},
        "C_死寂冰点": {"mcfi": -0.9, "mdi": 0.2, "meta": 0.10},
        "D_惰性衰退": {"mcfi": -0.6, "mdi": 0.9, "meta": 0.70},
        "E_衰退性撕裂": {"mcfi": -0.7, "mdi": 0.6, "meta": 0.70},
        "F_结构性上涨": {"mcfi": 0.3, "mdi": 1.2, "meta": 0.20},
    }

    def scale_coord(v):
        return {"mdi": v.get("mdi", 0) / 2.0, "meta": v.get("meta", 0) * 5.0, "mcfi": v.get("mcfi", 0)}

    current_v = {"mdi": curr_mdi, "mcfi": curr_mcfi, "meta": curr_meta}
    sim_scores = [calculate_cosine_similarity(scale_coord(current_v), scale_coord(archetypes[k])) for k in archetypes]

    regime_weights = {
        "BULL_MAIN": {"A_全面泡沫": 1.2, "F_结构性上涨": 1.1, "B_结构性撕裂": 1.0, "D_惰性衰退": 0.8, "E_衰退性撕裂": 0.7, "C_死寂冰点": 0.6},
        "RECOVERY": {"A_全面泡沫": 1.1, "F_结构性上涨": 1.2, "B_结构性撕裂": 1.0, "D_惰性衰退": 0.9, "E_衰退性撕裂": 0.8, "C_死寂冰点": 0.7},
        "RANGE_BOUND": {k: 1.0 for k in archetypes},
        "BEAR_STAGNANT": {"C_死寂冰点": 1.2, "D_惰性衰退": 1.1, "E_衰退性撕裂": 1.0, "A_全面泡沫": 0.7, "F_结构性上涨": 0.8, "B_结构性撕裂": 0.9},
        "BEAR_PANIC": {"C_死寂冰点": 1.3, "D_惰性衰退": 1.2, "E_衰退性撕裂": 1.1, "A_全面泡沫": 0.6, "F_结构性上涨": 0.6, "B_结构性撕裂": 0.8},
    }

    weights = regime_weights.get(regime, {k: 1.0 for k in archetypes})
    weighted_scores = [sim_scores[i] * weights.get(k, 1.0) for i, k in enumerate(archetypes.keys())]

    probs = apply_softmax(weighted_scores)
    probs_map = dict(zip(archetypes.keys(), probs))
    top_name = max(probs_map, key=probs_map.get)

    enum_map = {
        "A_全面泡沫": "MACRO_QUADRANT_BUBBLE",
        "B_结构性撕裂": "MACRO_QUADRANT_STRUCTURAL_TEAR",
        "C_死寂冰点": "MACRO_QUADRANT_FREEZE_POINT",
        "D_惰性衰退": "MACRO_QUADRANT_INERTIAL_DECLINE",
        "E_衰退性撕裂": "MACRO_QUADRANT_RECESSIONARY_TEAR",
        "F_结构性上涨": "MACRO_QUADRANT_STRUCTURAL_RALLY",
    }

    distribution = {enum_map[k]: round(probs_map[k], 4) for k in archetypes.keys()}

    return (
        {
            "market_regime": regime,
            "top_name": top_name,
            "top_id": enum_map.get(top_name, "UNKNOWN"),
            "distribution": distribution,
            "dyn": {"v": {"mcfi": round(v_mcfi, 4), "mdi": round(v_mdi, 4)}, "a": {"mcfi": round(a_mcfi, 4), "mdi": round(a_mdi, 4)}},
        },
        dt_scale,
    )


def compute_incremental_ist(current_metrics, state, dt_scale):
    prev_I = state.prev_I
    i_legacy = prev_I * 0.4
    narratives = current_metrics["narratives"]
    new_force = 0.0
    for item in narratives:
        conc = safe_float(item.get("concentration", 0.0), 0.0)
        mom = safe_float(item.get("semantic_momentum", 0.0), 0.0)
        new_force += conc * abs(mom)

    prev_emo = state.prev_emo_vec
    curr_emo = current_metrics["emo_vec"]
    v_disp = (
        math.sqrt(sum((safe_float(curr_emo.get(k, 0), 0.0) - safe_float(prev_emo.get(k, 0), 0.0)) ** 2 for k in curr_emo))
        if prev_emo
        else 0.15
    )

    mcfi_series = state.get_burn_in_series("mcfi")[-3:] + [current_metrics["mcfi"]]
    v_raw = 0.0
    a_raw = 0.0
    if len(mcfi_series) >= 2:
        v_raw = (mcfi_series[-1] - mcfi_series[-2]) * 4.0
    if len(mcfi_series) >= 3:
        a_raw = ((mcfi_series[-1] - mcfi_series[-2]) - (mcfi_series[-2] - mcfi_series[-3])) * 16.0

    v = v_raw * dt_scale
    a = a_raw * dt_scale
    I = max(0.05, i_legacy + new_force + v * 1.2 + a * 0.8 + v_disp)

    links = current_metrics["links"]
    max_s = 0.0
    if links:
        for link in links:
            score = safe_float(link.get("effective_coupling_score", 0.0), 0.0)
            freq = safe_float(link.get("frequency_percent", 0.0), 0.0) / 100.0
            s_val = score * freq
            if s_val > max_s:
                max_s = s_val

    emo = current_metrics["dom"]
    neg_e = math.sqrt(sum(abs(safe_float(emo.get(k, 0), 0.0)) ** 2 for k in ["fear", "anger", "disgust"]))
    penalty = 1.0 / (1.0 + math.exp(12.0 * (neg_e - 0.35)))
    S = max_s * penalty
    T = current_metrics["mdi"]

    return {"I": I, "S": S, "T": T, "penalty": penalty}


# ==============================================================================
# 🧮 跨日变量计算（分母奇点修复）
# ==============================================================================
def compute_incremental_crossday(current_metrics, state, current_ts):
    f = current_metrics["five_d"]
    epsilon = 0.05

    raw_momentum = (2.0 * f["I"]) / (max(f["Tm"], 0.05))
    direction = 1.0 if raw_momentum >= 0 else -1.0
    v_N = direction * math.sqrt(abs(raw_momentum))

    R_N = math.sqrt(f["C"] ** 2 + f["Sc"] ** 2 + epsilon)

    x_N_raw = v_N / R_N
    x_N = 5.0 * math.tanh(x_N_raw / 5.0)

    phi = f["A"] * x_N

    is_gap = (current_ts - state.last_ts > 7200) if state.last_ts > 0 else False
    if is_gap:
        v_phi = 0.0
        a_phi = 0.0
    else:
        v_phi = phi - state.prev_phi
        a_phi = v_phi - state.prev_v_phi

    gamma = (f["vet_C"] * f["vet_Tm"]) * (f["nov_C"] * f["nov_Tm"])
    u_trend = (gamma * (v_phi**2)) / (1.0 + abs(a_phi) + epsilon)
    aci_raw = (u_trend * (gamma + epsilon)) / (abs(v_N) * (1.0 + abs(a_phi)) + epsilon)
    aci = 1.0 - math.exp(-aci_raw * 15.0)

    arm = 0.0
    if not is_gap and state.prev_phi != 0.0:
        delta_aci = aci - state.prev_aci
        delta_phi = abs(phi - state.prev_phi)
        exponent = -((delta_aci + 0.01) / (delta_phi * abs(v_N) + 0.01)) * 3.0
        exponent = max(-50.0, min(exponent, 50.0))
        arm = 1.0 - math.exp(exponent)

    return {
        "phi": round(phi, 4),
        "v_phi": round(v_phi, 4),
        "a_phi": round(a_phi, 4),
        "aci": round(aci, 4),
        "arm": round(max(0.0, arm), 4),
        "x_N": round(x_N, 4),
        "v_N": round(v_N, 4),
    }


def load_garch_params():
    if os.path.exists(GARCH_CONFIG_FILE):
        try:
            with open(GARCH_CONFIG_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return {
        "fear": {"omega": 0.010, "alpha": 0.04, "beta": 0.88},
        "joy": {"omega": 0.010, "alpha": 0.05, "beta": 0.88},
        "sadness": {"omega": 0.008, "alpha": 0.03, "beta": 0.89},
        "trust": {"omega": 0.012, "alpha": 0.04, "beta": 0.89},
    }


# ==============================================================================
# 📈 GARCH 动态均值 + 平稳性约束与波动率锥推演
# ==============================================================================
def incremental_garch_forecast(current_metrics, state, sim_timeline):
    core_dims = ["fear", "joy", "sadness", "trust"]
    default_means = {"fear": -0.1, "joy": 0.2, "sadness": -0.2, "trust": 0.3}
    theta = load_garch_params()
    curr_emo = current_metrics["emo_vec"]
    curr_h = state.prev_h.copy()

    hist_slots = list(state.slots)
    dynamic_means = {}

    if len(hist_slots) < 4 and state.daily_ema_baseline is not None:
        dynamic_means = default_means.copy()
        dynamic_means.update(state.daily_ema_baseline)
        for k in core_dims:
            dynamic_means[k] = max(-0.5, min(0.5, safe_float(dynamic_means[k], 0.0)))
        print(" [GARCH] 冷启动使用昨日基线作为均值先验")
    elif len(hist_slots) >= 4:
        for dim in core_dims:
            dim_vals = [safe_float(s.get("emo_vec", {}).get(dim, default_means[dim]), default_means[dim]) for s in hist_slots]
            valid_vals = [v for v in dim_vals if -1.0 <= v <= 1.0]
            if len(valid_vals) >= 2:
                weights = [math.exp(-0.5 * (len(valid_vals) - 1 - i)) for i in range(len(valid_vals))]
                total_weight = sum(weights)
                ema_mean = sum(v * w for v, w in zip(valid_vals, weights)) / total_weight if total_weight > 0 else default_means[dim]
                dynamic_means[dim] = max(-0.5, min(0.5, ema_mean))
            else:
                dynamic_means[dim] = default_means[dim]
    else:
        dynamic_means = default_means.copy()

    for dim in core_dims:
        alpha_raw = theta[dim].get("alpha", 0.05)
        beta_raw = theta[dim].get("beta", 0.88)
        if alpha_raw + beta_raw >= 0.98:
            scale = 0.95 / (alpha_raw + beta_raw)
            theta[dim]["alpha"] = alpha_raw * scale
            theta[dim]["beta"] = beta_raw * scale

    current_h_update = {}
    for dim in core_dims:
        e_prev = safe_float(curr_emo.get(dim, 0.0), 0.0)
        h_prev = safe_float(curr_h.get(dim, 0.01), 0.01)
        e_mean = dynamic_means[dim]
        e_gap = e_prev - e_mean
        omega = theta[dim].get("omega", 0.01)
        alpha = theta[dim].get("alpha", 0.05)
        beta = theta[dim].get("beta", 0.88)
        h_next = omega + alpha * (e_gap**2) + beta * h_prev
        h_next = max(0.001, min(h_next, 0.4))
        current_h_update[dim] = h_next
        curr_h[dim] = h_next

    traj = []
    sim_emo = curr_emo.copy()
    sim_h = curr_h.copy()
    for step in sim_timeline:
        pw = safe_float(step.get("period_weight", 1.0), 1.0)
        step_vec = {}
        step_h = {}
        for dim in core_dims:
            e_prev = safe_float(sim_emo.get(dim, 0.0), 0.0)
            h_prev = safe_float(sim_h.get(dim, 0.01), 0.01)
            e_mean = dynamic_means[dim]
            e_gap = e_prev - e_mean
            omega = theta[dim].get("omega", 0.01)
            alpha = theta[dim].get("alpha", 0.05)
            beta = theta[dim].get("beta", 0.88)
            h_next = omega + alpha * pw * (e_gap**2) + beta * h_prev
            h_next = max(0.001, min(h_next, 0.4))
            shock = random.gauss(0, math.sqrt(h_next))
            e_next = e_prev + (e_mean - e_prev) * 0.1 * pw + shock
            e_next = max(-1.0, min(1.0, e_next))
            step_vec[dim] = e_next
            step_h[dim] = h_next
            sim_emo[dim] = e_next
            sim_h[dim] = h_next
        traj.append({"emotion": step_vec.copy(), "volatility": step_h.copy()})

    vol_cone = []
    for i, step in enumerate(traj):
        h_vals = [safe_float(v, 0.01) for v in step["volatility"].values()]
        avg_h = sum(h_vals) / len(h_vals) if h_vals else 0.01
        upper = avg_h * 2.0
        vol_cone.append({
            "period": f"T+{i + 1}",
            "avg_vol": round(avg_h, 4),
            "cone_upper": round(upper, 4),
        })

    return traj, vol_cone, current_h_update


# ==============================================================================
# 🚀 主执行锚点（核心逻辑）
# ==============================================================================
def _execute_cycle_core(time_slot):
    global stream_state
    state = load_or_init_stream_state()
    current_dt = datetime.now()
    current_ts = int(current_dt.timestamp())
    today_str = current_dt.strftime("%Y-%m-%d")

    if state.prev_anchor_dt is not None:
        delta_minutes = (current_dt - state.prev_anchor_dt).total_seconds() / 60.0
        scrape_window = min(max(int(delta_minutes), 5), 120)
    else:
        scrape_window = 30
    print(f"📡 采样时间窗: {scrape_window} 分钟 | 数据源模式: {DATA_SOURCE}")

    # 1. 双模数据获取（实时抓取 + 本地样本自动兜底）
    raw_text, count = "", 0
    if DATA_SOURCE in ["live", "auto"]:
        scraper = DataScraper()
        raw_text, count = scraper.scrape_recent(mins_ago=scrape_window)

    if count < 5:
        if DATA_SOURCE == "live":
            print(f"⚠️ 实时帖子不足 ({count} 条)，跳过本次推演。")
            send_feishu_alert("低样本警告", f"{time_slot} 仅抓取 {count} 条")
            return
        else:
            if DATA_SOURCE == "auto":
                print(f"ℹ️ 实时抓取样本不足 ({count} 条，可能处于非交易时段)，自动切换读取本地样本文件...")
            loader = FileDataLoader(file_path=SAMPLE_DATA_FILE)
            raw_text, count = loader.load_recent()
            if count < 3:
                print(f"⚠️ 本地样本亦不足 ({count} 条)，跳过本次推演。")
                return

    # 2. 归档纯言论底稿
    text_log_path = os.path.join(SPACE_DIR, f"纯言论底稿_{today_str}.txt")
    with open(text_log_path, "a", encoding="utf-8") as f:
        f.write(f"\n{'=' * 20} 锚点: {time_slot} {'=' * 20}\n{raw_text}\n")
    print(f"📄 纯言论底稿已保存 ({count} 条) -> {text_log_path}")

    # 3. 调用三轨高可用 LLM 进行行为金融学逆向标注
    commander = LLMCommander()
    report_json = commander.analyze(raw_text, time_slot)
    if not report_json:
        print("❌ 三轨 LLM 均未返回有效量化报告，请检查 .env 中的 API Key 或本地 Ollama 服务状态。")
        send_feishu_alert("LLM解析失败", time_slot)
        return

    raw_report = json.loads(report_json)
    if isinstance(raw_report, list):
        if len(raw_report) > 0 and isinstance(raw_report[0], dict) and "market_sentiment_summary" in raw_report[0]:
            report = raw_report[0]
        else:
            report = {}
            for item in raw_report:
                if isinstance(item, dict):
                    report.update(item)
    elif isinstance(raw_report, dict):
        report = raw_report
    else:
        report = {}

    # 4. 归档 LLM 原始量化 JSON 底稿
    llm_raw_path = os.path.join(LOAD_DIR, f"LLM量化底稿_{today_str}.txt")
    with open(llm_raw_path, "a", encoding="utf-8") as f:
        f.write(f"\n{'=' * 20} 锚点: {time_slot} {'=' * 20}\n{json.dumps(report, ensure_ascii=False, indent=2)}\n")
    print(f"🧠 LLM量化底稿已保存 -> {llm_raw_path}")

    # 5. 提取核心指标与相空间/IST/跨日演化计算
    metrics = extract_core_metrics(report)
    quad, dt_scale = compute_incremental_quadrant(metrics, state, current_dt, time_slot=time_slot)
    ist = compute_incremental_ist(metrics, state, dt_scale)
    cross = compute_incremental_crossday(metrics, state, current_ts)

    # 6. 生成未来推演时间轴与 GARCH 波动率锥
    sim_timeline = []
    slot = time_slot if time_slot in SCHEDULE_ROUTER else "0930"
    for i in range(3):
        if slot not in SCHEDULE_ROUTER:
            break
        info = SCHEDULE_ROUTER[slot]
        sim_timeline.append({"day": f"T+{i}", "type": info["type"], "period_weight": info["period_weight"]})
        slot = info["period"]

    emotion_traj, vol_cone, updated_h = incremental_garch_forecast(metrics, state, sim_timeline)

    # 7. 更新增量状态机
    state.prev_mcfi = metrics["mcfi"]
    state.prev_mdi = metrics["mdi"]
    state.prev_emo_vec = metrics["emo_vec"]
    state.prev_I = ist["I"]
    state.prev_S = ist["S"]
    state.prev_T = ist["T"]
    state.prev_penalty = ist["penalty"]
    state.prev_phi = cross["phi"]
    state.prev_v_phi = cross["v_phi"]
    state.prev_aci = cross["aci"]
    state.last_ts = current_ts
    state.prev_anchor_dt = current_dt
    state.prev_h = updated_h

    if time_slot == "1500" and len(state.slots) >= 4:
        last_emotions = [s["emo_vec"] for s in list(state.slots)[-4:]]
        avg_vec = {}
        for dim in ["fear", "joy", "sadness", "trust"]:
            vals = [safe_float(v.get(dim, 0.0), 0.0) for v in last_emotions]
            avg_vec[dim] = sum(vals) / len(vals)
        state.daily_ema_baseline = avg_vec
        print(f" [缓存] 今日情绪基线已保存: {avg_vec}")

    state.push_slot(
        time_slot,
        today_str,
        {
            "mcfi": metrics["mcfi"],
            "mdi": metrics["mdi"],
            "emo_vec": metrics["emo_vec"],
            "h": updated_h,
            "I": ist["I"],
            "S": ist["S"],
            "T": ist["T"],
            "phi": cross["phi"],
        },
    )
    save_stream_state()

    # 8. 输出实时状态火控包与历史切片归档
    payload = {
        "update_time": current_dt.strftime("%Y-%m-%d %H:%M:%S"),
        "data_slot": time_slot,
        "T0_Reality": {
            "mcfi": round(metrics["mcfi"], 4),
            "mdi": round(metrics["mdi"], 4),
            "quadrant": quad,
            "crossday": {"phi": cross["phi"], "aci": cross["aci"], "arm": cross["arm"]},
            "ist": {"I": round(ist["I"], 4), "S": round(ist["S"], 4), "T": round(ist["T"], 4)},
        },
        "T1_Forecast": {
            "emotion_trajectory": emotion_traj,
            "volatility_cone": vol_cone,
        },
    }
    atomic_write_json(STATE_FILE, payload)
    print(f"✅ 状态已更新 -> {STATE_FILE}")

    archive_path = os.path.join(LOAD_DIR, f"PMCSF_ARCHIVE_{today_str}.txt")
    with open(archive_path, "a", encoding="utf-8") as f:
        f.write(f"\n[{time_slot}] {json.dumps(payload, ensure_ascii=False)}\n")
    print(f"🗄️ 历史切片已归档 -> {archive_path}")


# ==============================================================================
# 🚀 带锁的执行入口
# ==============================================================================
def execute_cycle(time_slot):
    if not acquire_lock():
        print(f"⚠️ 上一轮任务未完成，跳过本次 {time_slot}")
        send_feishu_alert("任务跳过", f"{time_slot} 因锁超时被跳过")
        return
    try:
        _execute_cycle_core(time_slot)
    except Exception:
        print(f"💥 执行异常:\n{traceback.format_exc()}")
        send_feishu_alert("锚点执行异常", f"{time_slot}\n{traceback.format_exc()}")
    finally:
        release_lock()


# ==============================================================================
# 🕒 精确调度器与 CLI 入口
# ==============================================================================
def scheduled_job():
    now = datetime.now()
    cur = now.strftime("%H%M")
    if not STRICT_MARKET_HOURS or cur in SCHEDULE_ROUTER:
        execute_cycle(cur)


def main():
    print("🦅 PMCSF v17.5 流式增量引擎启动 (Open-Source Edition)")

    run_once = "--once" in sys.argv or os.getenv("PMCSF_RUN_ONCE", "0") == "1"
    print("🚀 [首次点火] 立即执行当前时间锚点分析...")
    execute_cycle(datetime.now().strftime("%H%M"))

    if run_once:
        print("🏁 单次运行模式 (--once) 执行完毕，程序正常退出。")
        return

    scheduler = BlockingScheduler()
    scheduler.add_job(
        scheduled_job,
        CronTrigger(minute="0,30", second=0),
        misfire_grace_time=60,
    )

    print("⏳ [点火完毕] 进入定时锚点监听模式（使用 `python3 pmcsf_engine.py --once` 可进行单次测试）...")
    scheduler.start()


if __name__ == "__main__":
    main()