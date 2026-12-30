# 更新日志

## v2.0.0
* 瘦身：删掉护眼关怀模块（配置 `enable_closed_care`、`care_*`、`prompt_app_closed_care` 全部移除）
* 瘦身：删掉应用使用时长统计（`enable_closed_event`、`duration_min_seconds`、`duration_max_hours`、`today_usage` 全部移除）
* 删除：告别豁免机制整块移除（`dialogue_end_keywords`、`farewell_exempt_max_hours` 及相关状态全删），不再区分「正常告别」，只看未回复时长
* 简化：删掉多会话白名单与数量淘汰（`session_whitelist`、`max_sessions` 移除），单次上报只判定主会话（最近说话的那个）
* 变更：`/app_closed` 接口路径与鉴权不变，手机脚本无需修改；返回字段只保留 ok/status/locked/triggered/received
* 变更：`get_recent_device_events` 不再返回今日用量汇总；配置项 28 → 15

## v1.11.0
* 新增：
  - 配置项 `unreplied_max_times`（默认 1）：同一条未回复最多抓包几次。1=旧版行为（只抓一次），2~10=抓满后暂停，0=不限次数（代码内兜底夹在 0~10）。
  - 两次抓包之间的最小间隔直接沿用现有的 `cooldown_minutes`（防刷冷却），不额外增加配置项。
  - `set_sensor_config` 新增 `unreplied_max_times` 参数（不改传 -1）；`get_sensor_config` 新增 `unreplied_max_times`。
  - 「抓包关键词」指令输出改为「本条未回复已抓：n/上限 次」，上限为 0 时显示「不限」。
* 变更：
  - 会话状态里的 `unreplied_consumed`（bool）升级为 `unreplied_trigger_count`（int）；读取旧状态文件时自动迁移（True→1，False→0），旧字段随下次落盘消失。
  - `get_sensor_config` 的 `unreplied_consumed` 字段改名为 `unreplied_trigger_count`。
* 原因：
  - 旧版「同一条未回复只抓一次」是写死的，抓过就锁死，用户想让它多抓几次只能等自己先发消息，不够灵活。

## v1.10.0
* 新增：
  - 会话隔离：所有对话状态（上次发言/上次抓包/关键词抓包/告别豁免/未回复已抓）改为按会话（UMO）分桶保存，不同聊天窗口互不串台，手机上报事件也会逐会话独立判定后各自注入。
  - 配置项 `session_whitelist`：只有白名单内的会话才参与记录与抓包，支持 `*` 通配，留空=全部生效（兼容旧行为）。微信好友消息等非目标会话不再影响计时基准。
  - 配置项 `max_sessions`（默认 20）：状态桶数量上限，超限淘汰最久未活跃会话。
  - `set_sensor_config` 新增 `session_whitelist` 参数（传「清空」恢复不过滤）；`get_sensor_config` 新增 `session_whitelist`、`active_sessions`。
  - 单次上报最多触发 `MAX_WAKEUP_SESSIONS`（3）个会话，避免多会话同时刷屏。
* 变更：
  - 运行状态文件从插件目录迁到 `data/plugin_data/astrbot_plugin_event_sensor/runtime_state.json`，符合 AstrBot 数据目录规范；旧文件首次启动自动迁移并备份为 `runtime_state.json.bak`。
  - 状态文件格式升级到 v2（按会话分桶），v1 旧格式会自动迁移到白名单第一个会话。
* 原因：
  - 旧版所有状态是全局单份，任何会话的消息都会覆盖同一组时间戳，导致换一个聊天窗口说话就把抓包基准冲掉。

## v1.9.0
* 新增：
  - 运行状态落盘 `runtime_state.json`：重载插件后「上次用户发言 / 上次机器人发言 / 上次抓包 / 关键词抓包 / 告别豁免」等计时基准不再归零，超过 24 小时的旧时间戳自动丢弃，写入走临时文件 + 原子替换，限频 5 秒/次。
  - 配置项 `farewell_exempt_max_hours`：告别豁免最长有效时长，默认 3 小时，超时后自动恢复未回复抓包；填 0 表示不限制。
  - `set_sensor_config` 新增可热改参数 `farewell_exempt_max_hours`；`get_sensor_config` 新增 `farewell_exempt_max_hours`、`farewell_exempt_remaining_minutes`、`unreplied_consumed`。
  - 「抓包关键词」指令输出补充：告别豁免上限与当前豁免状态、关键词抓包是否激活、本条未回复是否已抓过。
* 修复：
  - **关键词抓包（小狗雷达）几乎从未触发**：旧版 `_is_in_active_time()` 在判定「是否处于互动时间段」时顺手清空关键词抓包状态，而关键词抓包判定又要求「不在互动时间段」，导致状态刚激活就被自己清掉。现改为纯查询、无副作用，关键词抓包只按时间（5.5 小时）失效。
  - 告别豁免一旦触发就永久生效，之后再也不抓包：现在记录豁免起点，超时自动解除。
  - 同一条未回复会随时间推移被反复抓包：现在同一条只抓一次，等用户再发消息后复位。
* 原因：
  - 抓包判定依赖一堆「上次时间」，而插件重载（改配置、更新版本都会触发）会让这些时间全部归零，刚改完配置就漏抓。落盘后稳定性不再依赖插件生命周期。

## v1.8.0
* 新增：
  - 应用关闭事件分流：识别 `app_closed` / `close` 上报，恒定返回 `locked: 0`、`triggered: false`，从机制上杜绝「关掉软件立刻被拽回聊天软件」的死循环。
  - 使用时长统计：打开事件登记起点（同应用重复上报只保留最早，超过上限自动重新计时），关闭事件结算时长；只有超过下限、且不超过上限的记录才计入。
  - 今日分应用用量汇总：记录中新增 `duration_seconds` / `duration_minutes`，可按应用查询今日使用时长。
  - 护眼关怀（静默感知、非抓包）：长时使用或深夜退出时注入一句温和提醒，带冷却时间，可开关，且可限制只在常规互动时间段内插话，绝不触发拦截。
  - `get_recent_device_events` 工具升级：支持按应用名筛选，并返回今日用量汇总。
  - `set_sensor_config` 工具新增可热改参数：`enable_closed_care`、`care_duration_threshold_minutes`、`care_cooldown_minutes`、`care_late_night_start`、`care_late_night_end`、`care_require_active_window`。
  - 配置面板新增 10 项：`enable_closed_event`、`duration_min_seconds`、`duration_max_hours`、`enable_closed_care`、`care_duration_threshold_minutes`、`care_cooldown_minutes`、`care_late_night_start`、`care_late_night_end`、`care_require_active_window`、`prompt_app_closed_care`。
  - `抓包关键词` 指令的输出里补充了关闭事件开关、护眼关怀长时阈值 / 冷却 / 深夜时段的当前值，方便一眼核对。
* 修改：
  - 提示词模板统一走安全渲染：模板为空时用默认文案，占位符写错时回退默认文案并记日志，不再让对话任务崩掉。
  - `prompt_app_closed_care` 支持占位符 `{app_name}`、`{duration_minutes}`、`{minutes}`、`{total_minutes}`、`{time_str}`。
  - 时间区间判断、历史裁剪等重复逻辑合并复用，减少分支分叉。
  - `@register` 描述与 `metadata.yaml` 同步升级到 v1.8.0，并补齐 `short_desc` 字段。
* 修复：
  - 修复上一版改动中 `抓包关键词` 指令返回文案的 f-string 拼接断裂（行尾换行转义被写成真实换行导致插件无法加载）。
  - 非法时间格式（非 `HH:MM`）现在会被拒绝并提示，不会再写脏配置。
* 原因：
  - 关闭应用属于「人主动离开」的信号，把它当成抓包事件会在逻辑上自相矛盾（关掉 App 反而被弹回 App）；同时关闭事件本身就是唯一能拿到「用了多久」的时间点，顺势接入时长统计与护眼关怀，感知能力更完整也更温柔。

## v1.7.0
* 新增：
  - 配置项 `history_keep_days`：历史事件保留天数，默认 `1`，即只留当天。
  - 配置项 `history_max_records`：条数保底上限，默认 `500`，防止高频上报把文件撑爆。
  - 启动时自动清一次历史（`_prune_history_file`），日常不用手动管。
* 修改：
  - 历史保留策略由「最近 100 条」改为「按天保留」，不再出现跨天旧数据残留。
  - 历史文件改为原子写入（先写 `.tmp` 再替换），避免写入中途失败损坏文件。
  - `metadata.yaml`（v1.6.0）与 `@register`（1.5.0）版本号不一致，统一为 v1.7.0。
* 原因：
  - 「最近 100 条」在高频上报时只覆盖几个小时、低频时又横跨好几天，旧数据永远不落底；改为按天保留后行为可预期，也符合隐私最小化。
