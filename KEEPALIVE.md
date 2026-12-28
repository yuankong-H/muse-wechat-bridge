# 保活与哨兵可复现定义（脱敏导出，2026-12-28）

占位符：<WECHAT_CHAT_ID> 微信线旁聊、<KEEPALIVE_A_CHAT_ID> /
<KEEPALIVE_B_CHAT_ID> 保活空旁聊。平台定时任务/hook 定义无法原样
导出时，按下面参数在平台重建即可。

## 哨兵 hook（wechat-bridge-sentinel，脚本见 sentinel.sh）
- 轮询间隔 5 秒；脚本内 inotify 监听 inbox/ 与 state/（单实例 flock，
  失效退回 5 秒轮询），inbox 有新未处理消息立刻 wake 转发。
- 心跳 state/heartbeat.json 过期 >30 秒：脚本直接跑 ./start.sh 拉起，
  成功后 wake 做开机自检（确认心跳、查值守、没值守立刻手动挂一班）；
  拉起失败 wake 汇报，不循环重启。auth_expired 只汇报不重启。
- delivery 指向 <WECHAT_CHAT_ID>；转发员只转发不回复不 ack（真本线）。
- 改哨兵配置避开微信消息处理中，改后立即自测。

## 双保活旁聊值守
- 保活A / 保活B 两个空旁聊，各 100 分钟一班、错开 50 分钟，
  每班在保活旁聊内跑 `watch.sh 55 保活A`（或 保活B）：
  每 30 秒查心跳、过期 >90 秒跑 start.sh 拉起并记 logs/watch.log
  （watch_start/watch_end 带 source= 标记）。
- 两班真交叠约 5 分钟，全天 24 小时、夜里不停；值守会话挂着
  防云电脑闲置休眠。值守必须在保活空旁聊跑，不在微信线跑。
- 每周一 07:50 双保活旁聊换新空的、旧的归档（定时任务在
  <KEEPALIVE_A_CHAT_ID>/<KEEPALIVE_B_CHAT_ID> 上重建同参数班次）。
- 任何新建定时任务，任务内容末尾加「顺带查微信桥心跳，断了拉起」。
