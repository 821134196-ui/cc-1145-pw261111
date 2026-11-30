#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
quota-exchange-sim — 跨三模拟集群的配额交换仿真

场景
----
集群 C1 / C2 / C3, 团队 A / B, 每集群容量 200, 每团队初始额度 100。
交换 X1(两条腿, 各集群内部零和):
    腿1 @C1: A 把 40 让给 B   (A-40, B+40)
    腿2 @C2: B 把 40 让给 A   (B-40, A+40)
协调者部署在 C3。固定事件序列: 交换写入一边后, C2 与 {C1, C3} 之间发生
网络分区 (t=8..13), 分区期间 C2 继续接受续租和新的短作业, 之后恢复。

比较的协议
----------
2PC         先锁双方: 并行 prepare 冻结两侧借记额, 都 YES 才 commit;
            分区期间未决 cohort 一直锁定(阻塞)。
SAGA-NAIVE  朴素补偿: 先在 C1 提交腿1, 再提交腿2, 失败则反向补偿;
            未结算贷入额度"可花"(乐观)。
SAGA-HOLD   预留+补偿: 先在 C2 冻结腿2借记额(持久 hold), 再提交腿1;
            未结算贷入额度不可花; 腿2失败则补偿腿1。
SAGA-TTL    同 SAGA-HOLD, 但 hold 带 TTL=3: 分区超期自动释放冻结,
            释放后腿2必须失败关闭(fail-closed), 交换走补偿。

每 tick 校验的不变量
--------------------
I1 集群内守恒   Σ(total + pending) == capacity     —— 额度不生不灭
I3 许可安全(硬) used <= total + pending            —— 已许可作业不被夺走
I3' 偿付能力    used <= total                      —— 此刻补偿也可偿付
I4 预留安全     used + holds <= total              —— 不确定时保留容量不被打穿
接单规则(I5)    q <= total - used - holds           —— 未结算贷入不可花
               (SAGA-NAIVE 例外: q <= free + pending, 用于演示后果)
"""
from __future__ import annotations

from dataclasses import dataclass, field

TEAMS = ("A", "B")
CLUSTERS = ("C1", "C2", "C3")
CAPACITY = 200
PER_TEAM = 100
XID = "X1"
AMOUNT = 40
PARTITION_T = 8      # 分区开始(含): 该 tick 起到达 C2 链路的消息被压住
HEAL_T = 13          # 恢复(含): 被压住的消息按发送顺序补投
T_END = 20

# 交换的两条腿: (所在集群, 借方团队, 贷方团队, 数量)
LEG1 = ("C1", "A", "B", AMOUNT)   # A 在 C1 上让 40 给 B
LEG2 = ("C2", "B", "A", AMOUNT)   # B 在 C2 上让 40 给 A


# ---------------------------------------------------------------- 账本

@dataclass
class TeamLedger:
    total: int = PER_TEAM   # 已结算自有额度
    used: int = 0           # 已签发给作业的许可(在跑)
    holds: int = 0          # 为在途交换借记而冻结的预留
    pending: int = 0        # 交换贷入但未结算(默认不可花)

    @property
    def free(self) -> int:
        """可安全接单的水位: 已结算、未占用、未冻结。"""
        return self.total - self.used - self.holds


@dataclass
class Hold:
    xid: str
    team: str
    amount: int
    kind: str               # '2pc-prepare' | 'saga-hold'
    expiry: int | None      # None = 持久, 直到协议解决
    start: int = 0
    end: int | None = None


@dataclass
class Job:
    jid: str
    cluster: str
    team: str
    qty: int
    duration: int | None    # None=长作业(靠续租); 否则准入后 duration tick 完成
    submit_t: int = 0
    admit_t: int | None = None
    complete_t: int | None = None


# ---------------------------------------------------------------- 网络

class Network:
    """单跳时延 1 tick; 分区期间消息不丢, 压住到恢复后按序补投。"""

    def __init__(self):
        self.pending: list[list] = []   # [arrival, src, dst, payload]
        self.blocked_pairs: set[frozenset] = set()

    def send(self, t, src, dst, payload):
        self.pending.append([t + 1, src, dst, payload])

    def partition(self, isolated: str, others):
        for o in others:
            self.blocked_pairs.add(frozenset((isolated, o)))

    def heal(self, isolated: str, others):
        for o in others:
            self.blocked_pairs.discard(frozenset((isolated, o)))

    def deliver_due(self, t):
        due, keep = [], []
        for m in self.pending:
            if m[0] <= t and frozenset((m[1], m[2])) not in self.blocked_pairs:
                due.append(m)
            else:
                keep.append(m)
        self.pending = keep
        return due


# ---------------------------------------------------------------- 集群

class Cluster:
    def __init__(self, sim, name):
        self.sim = sim
        self.name = name
        self.capacity = CAPACITY
        self.ledger = {t: TeamLedger() for t in TEAMS}
        self.holds: list[Hold] = []          # 冻结记录(含协议种类/过期)
        self.prepared: dict[str, tuple] = {} # 2PC: xid -> leg
        self.saga_legs: dict[str, tuple] = {}# saga: xid -> leg(本集群腿)
        self.compensated: set[str] = set()
        self.queues: dict[str, list[Job]] = {t: [] for t in TEAMS}  # 严格 FIFO
        self.log: list[str] = []

    def slog(self, msg):
        self.log.append(f"t={self.sim.t:2d}  {msg}")

    # ---- 接单: 唯一的额度入口, 所有协议共用 ----
    def try_admit(self, job: Job, t: int) -> bool:
        L = self.ledger[job.team]
        spendable = L.free + (L.pending if self.sim.cfg["spend_pending"] else 0)
        if job.qty > spendable:
            return False
        L.used += job.qty
        job.admit_t = t
        if job.duration is not None:
            self.sim.completions[job.jid] = t + job.duration
        self.slog(f"准入 {job.jid}({job.team}+{job.qty})  "
                  f"[total={L.total} used={L.used} holds={L.holds} pending={L.pending}]")
        return True

    def submit(self, job: Job, t: int):
        job.submit_t = t
        self.sim.jobs[job.jid] = job
        if not self.try_admit(job, t):
            self.queues[job.team].append(job)
            L = self.ledger[job.team]
            self.slog(f"排队 {job.jid}({job.team} 需{job.qty})  "
                      f"[可花水位不足: total={L.total} used={L.used} "
                      f"holds={L.holds} pending={L.pending}]")

    def retry_queues(self, t: int):
        for team in TEAMS:
            q = self.queues[team]
            while q and self.try_admit(q[0], t):
                self.slog(f"队首唤醒 {q[0].jid}(等待 {t - q[0].submit_t} tick)")
                q.pop(0)

    def complete(self, jid: str, t: int):
        job = self.sim.jobs[jid]
        L = self.ledger[job.team]
        L.used -= job.qty
        job.complete_t = t
        self.slog(f"完成 {jid}({job.team}-{job.qty})  [used={L.used}]")

    def renew(self, jid: str, t: int):
        job = self.sim.jobs.get(jid)
        if job is None or job.admit_t is None or job.complete_t is not None:
            self.sim.anomalies.append((t, f"{self.name}: 续租 {jid} 但许可不存在!"))
            return
        # 续租不新增额度: 许可早已计入 used, 交换只能动 total-used-holds,
        # 因此已许可作业永远不会被交换"悄悄夺走"。
        self.slog(f"续租 {jid}({job.team} 许可{job.qty}保留, 无需新额度)")
        self.sim.renew_ok += 1

    # ---- 冻结(预留) ----
    def place_hold(self, xid, leg, kind, ttl, t) -> bool:
        _, debit, _, amount = leg
        L = self.ledger[debit]
        if L.used + L.holds + amount > L.total:   # 借记可行性: 不动已许可与已冻结
            return False
        L.holds += amount
        self.holds.append(Hold(xid, debit, amount, kind,
                               None if ttl is None else t + ttl, start=t))
        return True

    def release_hold(self, xid, t, reason):
        for h in self.holds:
            if h.xid == xid and h.end is None:
                self.ledger[h.team].holds -= h.amount
                h.end = t
                self.sim.hold_intervals.append(
                    (self.name, h.team, h.amount, h.kind, h.start, t))
                self.slog(f"解冻 {h.team}+{h.amount}({h.kind}, {reason})")
                return h
        return None

    def expire_holds(self, t):
        for h in list(self.holds):
            if h.end is None and h.expiry is not None and h.expiry <= t:
                self.release_hold(h.xid, t, "TTL到期")
                self.sim.net.send(t, self.name, "COORD",
                                  ("HOLD_EXPIRED", h.xid))
                self.slog(f"hold {h.xid} 已过期 -> 通知协调者(交换将失败关闭)")

    # ---- 协议消息 ----
    def handle(self, msg, t):
        kind = msg[0]
        if kind == "PREPARE":                       # 2PC: 冻结借记额
            _, xid, leg = msg
            if self.place_hold(xid, leg, "2pc-prepare", None, t):
                self.prepared[xid] = leg
                self.slog(f"PREPARE {xid}: 冻结 {leg[1]}+{leg[3]}, 投 YES")
                self.sim.net.send(t, self.name, "COORD", ("YES", xid, self.name))
            else:
                self.slog(f"PREPARE {xid}: 借记额不足, 投 NO")
                self.sim.net.send(t, self.name, "COORD", ("NO", xid, self.name))
        elif kind == "COMMIT":                      # 2PC: 落实转账(集群内零和)
            _, xid = msg
            leg = self.prepared.pop(xid)
            _, debit, credit, amount = leg
            self.release_hold(xid, t, "commit")
            self.ledger[debit].total -= amount
            self.ledger[credit].total += amount
            self.slog(f"COMMIT {xid}: {debit}-{amount} {credit}+{amount} 已结算")
            self.sim.net.send(t, self.name, "COORD", ("COMMITTED", xid, self.name))
        elif kind == "ABORT":                       # 2PC: 释放冻结
            _, xid = msg
            if xid in self.prepared:
                self.prepared.pop(xid)
                self.release_hold(xid, t, "abort")
                self.slog(f"ABORT {xid}: 冻结已释放")
        elif kind == "HOLD_REQ":                    # saga: 先冻结对侧借记额
            _, xid, leg = msg
            ttl = self.sim.cfg["hold_ttl"]
            if self.place_hold(xid, leg, "saga-hold", ttl, t):
                self.saga_legs[xid] = leg
                self.slog(f"HOLD {xid}: 冻结 {leg[1]}+{leg[3]}"
                          f"(TTL={ttl if ttl is not None else '持久'})")
                self.sim.net.send(t, self.name, "COORD", ("HOLD_ACK", xid))
            else:
                self.sim.net.send(t, self.name, "COORD", ("HOLD_REJECT", xid))
        elif kind == "LEG1":                        # saga: 提交腿1(贷入记 pending)
            _, xid, leg = msg
            _, debit, credit, amount = leg
            self.ledger[debit].total -= amount
            self.ledger[credit].pending += amount
            self.saga_legs[xid] = leg
            spendable = "可花" if self.sim.cfg["spend_pending"] else "不可花"
            self.slog(f"LEG1 {xid}: {debit}-{amount} 已结算, "
                      f"{credit}+{amount} 记 pending({spendable})")
            self.sim.net.send(t, self.name, "COORD", ("LEG1_ACK", xid))
        elif kind == "LEG2":                        # 朴素 saga: 无预留直接提交腿2
            _, xid, leg = msg
            _, debit, credit, amount = leg
            L = self.ledger[debit]
            if L.used + amount <= L.total:          # 只护许可, 无冻结可扣
                L.total -= amount
                self.ledger[credit].total += amount
                self.slog(f"LEG2 {xid}: {debit}-{amount} {credit}+{amount} 已结算")
                self.sim.net.send(t, self.name, "COORD", ("LEG2_ACK", xid))
            else:
                self.slog(f"LEG2 {xid}: 失败! {debit} 余量 "
                          f"{L.total - L.used} < {amount}(分区期间被新单占用)")
                self.sim.net.send(t, self.name, "COORD", ("LEG2_FAIL", xid))
        elif kind == "LEG2_CONFIRM":                # hold-saga: 把冻结转为真实借记
            _, xid = msg
            leg = self.saga_legs.pop(xid)           # HOLD_REQ 时存下的本集群腿
            _, debit, credit, amount = leg
            live = any(h.xid == xid and h.end is None for h in self.holds)
            if live:
                self.release_hold(xid, t, "confirm")
                self.ledger[debit].total -= amount
                self.ledger[credit].total += amount
                self.slog(f"LEG2 {xid}: 冻结转结算 {debit}-{amount} {credit}+{amount}")
                self.sim.net.send(t, self.name, "COORD", ("LEG2_ACK", xid))
            else:
                # 失败关闭: 冻结已释放(可能协调者已在补偿), 绝不能乐观入账,
                # 否则补偿+入账会双重计额, 破坏守恒。
                self.slog(f"LEG2 {xid}: 失败关闭(hold 已不存在)")
                self.sim.net.send(t, self.name, "COORD", ("LEG2_FAIL", xid))
        elif kind == "SETTLE":                      # saga: 贷入转正
            _, xid = msg
            leg = self.saga_legs.pop(xid)
            _, _, credit, amount = leg
            self.ledger[credit].pending -= amount
            self.ledger[credit].total += amount
            self.slog(f"SETTLE {xid}: {credit}+{amount} 转正, 可花")
            self.sim.net.send(t, self.name, "COORD", ("SETTLED", xid))
        elif kind == "COMPENSATE":                  # saga: 反向补偿腿1
            _, xid = msg
            if xid in self.compensated:
                return
            self.compensated.add(xid)
            leg = self.saga_legs.pop(xid)
            _, debit, credit, amount = leg
            self.ledger[credit].pending -= amount   # 收回未结算贷入(从未被花)
            self.ledger[debit].total += amount
            self.slog(f"COMPENSATE {xid}: 收回 {credit} 的 pending, "
                      f"退还 {debit}+{amount}")
            self.sim.net.send(t, self.name, "COORD", ("COMPENSATED", xid))


# ---------------------------------------------------------------- 协调者

class Coordinator:
    """部署在 C3; 只与各集群交换消息, 不假设全局时钟。"""

    def __init__(self, sim):
        self.sim = sim
        self.state = "idle"
        self.votes: set[str] = set()
        self.committed: set[str] = set()
        self.log: list[str] = []

    def clog(self, msg):
        self.log.append(f"t={self.sim.t:2d}  {msg}")

    def start(self, t):
        cfg = self.sim.cfg
        net = self.sim.net
        if cfg["protocol"] == "2pc":
            self.state = "preparing"
            net.send(t, "COORD", LEG1[0], ("PREPARE", XID, LEG1))
            net.send(t, "COORD", LEG2[0], ("PREPARE", XID, LEG2))
            self.clog(f"发起 {XID}: 并行 PREPARE -> C1, C2")
        elif cfg["hold_first"]:
            self.state = "holding"
            net.send(t, "COORD", LEG2[0], ("HOLD_REQ", XID, LEG2))
            self.clog(f"发起 {XID}: 先在 {LEG2[0]} 冻结腿2借记额")
        else:
            self.state = "leg1"
            net.send(t, "COORD", LEG1[0], ("LEG1", XID, LEG1))
            self.clog(f"发起 {XID}: 直接在 {LEG1[0]} 提交腿1(无预留)")

    def handle(self, msg, t):
        kind = msg[0]
        net = self.sim.net
        if kind == "YES":
            self.votes.add(msg[2])
            self.clog(f"收到 YES <- {msg[2]} ({len(self.votes)}/2)")
            if len(self.votes) == 2 and self.state == "preparing":
                self.state = "committing"
                net.send(t, "COORD", LEG1[0], ("COMMIT", XID))
                net.send(t, "COORD", LEG2[0], ("COMMIT", XID))
                self.clog("两票齐 -> 发送 COMMIT")
        elif kind == "NO":
            if self.state == "preparing":
                self.state = "aborting"
                net.send(t, "COORD", LEG1[0], ("ABORT", XID))
                net.send(t, "COORD", LEG2[0], ("ABORT", XID))
                self.clog("收到 NO -> 中止")
        elif kind == "COMMITTED":
            self.committed.add(msg[2])
            if len(self.committed) == 2:
                self._finish("committed", t)
        elif kind == "HOLD_ACK":
            self.state = "leg1"
            net.send(t, "COORD", LEG1[0], ("LEG1", XID, LEG1))
            self.clog("对侧已冻结 -> 提交腿1到 C1")
        elif kind == "HOLD_REJECT":
            self._finish("aborted", t)
        elif kind == "LEG1_ACK":
            if self.sim.cfg["hold_first"]:
                self.state = "confirming"
                net.send(t, "COORD", LEG2[0], ("LEG2_CONFIRM", XID))
                self.clog("腿1已提交 -> 请 C2 把冻结转为结算")
            else:
                self.state = "leg2"
                net.send(t, "COORD", LEG2[0], ("LEG2", XID, LEG2))
                self.clog("腿1已提交 -> 直接提交腿2到 C2")
        elif kind == "LEG2_ACK":
            self.state = "settling"
            net.send(t, "COORD", LEG1[0], ("SETTLE", XID))
            self.clog("腿2已结算 -> 通知 C1 贷入转正")
        elif kind == "LEG2_FAIL":
            self._compensate(t, "腿2失败")
        elif kind == "HOLD_EXPIRED":
            self._compensate(t, "hold 过期(失败关闭)")
        elif kind == "SETTLED":
            self._finish("committed", t)
        elif kind == "COMPENSATED":
            self._finish("compensated", t)

    def _compensate(self, t, why):
        if self.state in ("compensating", "done"):
            return
        self.state = "compensating"
        self.sim.net.send(t, "COORD", LEG1[0], ("COMPENSATE", XID))
        self.clog(f"{why} -> 补偿腿1")

    def _finish(self, outcome, t):
        if self.state == "done":
            return
        self.state = "done"
        self.sim.exchange_outcome = (outcome, t)
        self.clog(f"交换 {XID} 结局: {outcome}")


# ---------------------------------------------------------------- 仿真

CONFIGS = {
    "2PC":        dict(protocol="2pc",  spend_pending=False,
                       hold_first=False, hold_ttl=None),
    "SAGA-NAIVE": dict(protocol="saga", spend_pending=True,
                       hold_first=False, hold_ttl=None),
    "SAGA-HOLD":  dict(protocol="saga", spend_pending=False,
                       hold_first=True,  hold_ttl=None),
    "SAGA-TTL":   dict(protocol="saga", spend_pending=False,
                       hold_first=True,  hold_ttl=3),
}

# 固定事件序列(所有策略共用同一份)
SCRIPT = {
    1:  [("submit", "J1", "A", "C1", 30, None),   # 长作业
         ("submit", "J0", "A", "C3", 40, None)],  # C3 自己的活, 旁观
    2:  [("submit", "J2", "B", "C2", 20, None)],
    3:  [("submit", "J3", "B", "C2", 25, None)],
    4:  [("submit", "J4", "B", "C1", 10, None)],  # t=18 完成
    5:  [("exchange",)],
    8:  [("partition",)],
    9:  [("renew", "J3"), ("renew", "J1")],       # 分区期间续租
    10: [("submit", "J5", "B", "C2", 30, 5)],     # 分区期间新短作业
    11: [("renew", "J2")],
    12: [("submit", "J6", "B", "C1", 95, None)],  # 想吃 C1 上未结算的贷入
    13: [("heal",)],
    15: [("renew", "J0")],
    16: [("submit", "J7", "A", "C1", 30, None)],  # 恢复后接单探针
    18: [("complete", "J4")],
    19: [("submit", "J8", "A", "C2", 15, None)],  # 恢复后可用量探针
}


class Sim:
    def __init__(self, name):
        self.name = name
        self.cfg = CONFIGS[name]
        self.t = 0
        self.clusters = {c: Cluster(self, c) for c in CLUSTERS}
        self.net = Network()
        self.coord = Coordinator(self)
        self.jobs: dict[str, Job] = {}
        self.completions: dict[str, int] = {}
        self.violations: list[tuple] = []      # (t, inv, cluster, team, detail)
        self.anomalies: list[tuple] = []
        self.hold_intervals: list[tuple] = []
        self.exchange_outcome = None
        self.renew_ok = 0

    # ---- 主循环 ----
    def run(self):
        for t in range(1, T_END + 1):
            self.t = t
            # 先执行脚本(分区/恢复在 tick 伊始生效), 再投递消息
            for ev in SCRIPT.get(t, []):
                self._script(ev, t)
            for _, src, dst, payload in self.net.deliver_due(t):
                self._deliver(dst, payload, t)
            for c in self.clusters.values():
                c.expire_holds(t)
            # 动态排程的短作业完成
            for jid, ct in list(self.completions.items()):
                if ct == t:
                    self.clusters[self.jobs[jid].cluster].complete(jid, t)
                    del self.completions[jid]
            for c in self.clusters.values():
                c.retry_queues(t)
            self.check_invariants(t)
        self.check_final()

    def _deliver(self, dst, payload, t):
        if dst == "COORD":
            self.coord.handle(payload, t)
        else:
            self.clusters[dst].handle(payload, t)

    def _script(self, ev, t):
        op = ev[0]
        if op == "submit":
            _, jid, team, cname, qty, dur = ev
            self.clusters[cname].submit(Job(jid, cname, team, qty, dur), t)
        elif op == "renew":
            job = self.jobs[ev[1]]
            self.clusters[job.cluster].renew(ev[1], t)
        elif op == "complete":
            job = self.jobs[ev[1]]
            self.clusters[job.cluster].complete(ev[1], t)
        elif op == "exchange":
            self.coord.start(t)
        elif op == "partition":
            self.net.partition("C2", ("C1", "C3", "COORD"))
            self.coord.clog("** 网络分区: C2 与 {C1,C3,COORD} 隔离 **")
        elif op == "heal":
            self.net.heal("C2", ("C1", "C3", "COORD"))
            self.coord.clog("** 分区恢复, 被压消息补投 **")

    # ---- 不变量 ----
    def check_invariants(self, t):
        for c in self.clusters.values():
            s = sum(L.total + L.pending for L in c.ledger.values())
            if s != c.capacity:
                self.violations.append(
                    (t, "I1 集群内守恒", c.name, "-",
                     f"Σ(total+pending)={s} != {c.capacity}"))
            for team, L in c.ledger.items():
                if L.used > L.total + L.pending:
                    self.violations.append(
                        (t, "I3 许可安全(硬)", c.name, team,
                         f"used={L.used} > total+pending={L.total + L.pending}"))
                if L.used > L.total:
                    self.violations.append(
                        (t, "I3' 补偿偿付能力", c.name, team,
                         f"used={L.used} > total={L.total}(在透支未结算额度)"))
                if L.used + L.holds > L.total:
                    self.violations.append(
                        (t, "I4 预留安全", c.name, team,
                         f"used+holds={L.used + L.holds} > total={L.total}"))

    def check_final(self):
        if self.exchange_outcome is None:
            self.anomalies.append((T_END, "交换未决!"))
        for team in TEAMS:
            tot = sum(self.clusters[c].ledger[team].total for c in CLUSTERS)
            if tot != PER_TEAM * len(CLUSTERS):
                self.violations.append(
                    (T_END, "I2 全局团队守恒", "ALL", team,
                     f"Σtotal={tot} != {PER_TEAM * len(CLUSTERS)}"))

    # ---- 报告 ----
    def report(self):
        out = []
        w = out.append
        w(f"\n{'=' * 66}\n策略: {self.name}\n{'=' * 66}")
        oc, ot = self.exchange_outcome
        w(f"交换 {XID} 结局: {oc}  @t={ot}")

        # 不变量汇总(去重: 同一不变量同一对象记首次窗口)
        if not self.violations:
            w("不变量: I1 ✓  I2 ✓  I3 ✓  I3' ✓  I4 ✓   (全部通过)")
        else:
            seen = {}
            for (t, inv, cname, team, detail) in self.violations:
                key = (inv, cname, team)
                seen.setdefault(key, [t, t, detail])
                seen[key][1] = t
            for (inv, cname, team), (t0, t1, detail) in seen.items():
                w(f"  ✗ {inv} @ {cname}/{team}  t={t0}..{t1}  {detail}")

        if self.hold_intervals:
            w("冻结窗口(不确定期保留的容量):")
            for cname, team, amt, kind, t0, t1 in self.hold_intervals:
                w(f"  {team}@{cname} {amt} 单位  t={t0}..{t1} ({t1 - t0} tick, {kind})")
        else:
            w("冻结窗口: 无(未做任何预留)")

        w("作业台账:")
        for jid in ("J0", "J1", "J2", "J3", "J4", "J5", "J6", "J7", "J8"):
            j = self.jobs[jid]
            if j.admit_t is None:
                L = self.clusters[j.cluster].ledger[j.team]
                feas = "可行" if j.qty <= L.free else "不可行"
                w(f"  {jid} {j.team}@{j.cluster} q={j.qty:3d} 提交t={j.submit_t:2d}  "
                  f"未准入(期末{feas}: 需{j.qty}/余{L.free})")
            else:
                comp = f"完成t={j.complete_t:2d}" if j.complete_t else "在跑"
                w(f"  {jid} {j.team}@{j.cluster} q={j.qty:3d} 提交t={j.submit_t:2d}  "
                  f"准入t={j.admit_t:2d}(等{j.admit_t - j.submit_t})  {comp}")
        w(f"续租成功 {self.renew_ok} 次, 失败 0 次(许可不可剥夺)" if not self.anomalies
          else f"异常: {self.anomalies}")

        w("期末账本(恢复后的实际可用量):")
        w(f"  {'':4}{'total':>6}{'used':>6}{'holds':>6}{'pending':>8}{'free':>6}")
        for cname in CLUSTERS:
            for team in TEAMS:
                L = self.clusters[cname].ledger[team]
                w(f"  {team}@{cname}{L.total:>6}{L.used:>6}{L.holds:>6}"
                  f"{L.pending:>8}{L.free:>6}")

        w("各集群本地视角(只见自己的操作顺序):")
        for cname in CLUSTERS:
            w(f"  --- {cname} 本地日志 ---")
            for i, line in enumerate(self.clusters[cname].log, 1):
                w(f"   {i:2d}| {line}")
        w("  --- 协调者(C3)日志 ---")
        for i, line in enumerate(self.coord.log, 1):
            w(f"   {i:2d}| {line}")
        return "\n".join(out)


def comparison(sims):
    rows = ["\n" + "=" * 76 + "\n四策略对比(同一固定事件序列)\n" + "=" * 76]
    hdr = (f"{'指标':<24}" + "".join(f"{s.name:>16}" for s in sims))
    rows.append(hdr)
    rows.append("-" * len(hdr))

    def row(label, fn):
        rows.append(f"{label:<24}" + "".join(f"{fn(s):>16}" for s in sims))

    row("交换结局@t", lambda s: f"{s.exchange_outcome[0]}@{s.exchange_outcome[1]}")
    row("许可硬违规(tick数)", lambda s: str(sum(
        1 for v in s.violations if v[1].startswith("I3 "))))
    row("透支未结算窗口(tick)", lambda s: str(sum(
        1 for v in s.violations if v[1].startswith("I3'"))))
    row("预留被打穿(tick数)", lambda s: str(sum(
        1 for v in s.violations if v[1].startswith("I4"))))

    def frozen(s):
        return str(sum(amt * (t1 - t0)
                       for _, _, amt, _, t0, t1 in s.hold_intervals))
    row("冻结总量(单位·tick)", frozen)

    def jstat(s, jid):
        j = s.jobs[jid]
        return f"准@t{j.admit_t}" if j.admit_t is not None else "未准入"
    for jid in ("J5", "J6", "J7", "J8"):
        row(f"{jid} 准入", lambda s, j=jid: jstat(s, j))
    row("期末 B@C2 可用", lambda s: str(s.clusters["C2"].ledger["B"].free))
    row("期末 A@C1 可用", lambda s: str(s.clusters["C1"].ledger["A"].free))
    return "\n".join(rows)


def main():
    sims = []
    for name in CONFIGS:
        sim = Sim(name)
        sim.run()
        sims.append(sim)
        print(sim.report())
    print(comparison(sims))


if __name__ == "__main__":
    main()
