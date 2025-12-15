# rules/engine.py
from __future__ import annotations
import ast, operator as op, yaml, pathlib
from typing import Any, Dict, List, Tuple

OPS = {
    ast.Add: op.add, ast.Sub: op.sub, ast.Mult: op.mul, ast.Div: op.truediv, ast.Mod: op.mod, ast.Pow: op.pow, ast.USub: op.neg,
    ast.Eq: op.eq, ast.NotEq: op.ne, ast.Lt: op.lt, ast.LtE: op.le, ast.Gt: op.gt, ast.GtE: op.ge,
    ast.And: lambda a, b: a and b, ast.Or: lambda a, b: a or b, ast.Not: op.not_,
}

class SafeEval(ast.NodeVisitor):
    def __init__(self, names: Dict[str, Any]): self.names = names
    def visit(self, node):
        if isinstance(node, ast.Expression): return self.visit(node.body)
        if isinstance(node, ast.Constant): return node.value
        if isinstance(node, ast.Name): return self.names.get(node.id, None)
        if isinstance(node, ast.UnaryOp) and type(node.op) in (ast.USub, ast.Not): return OPS[type(node.op)](self.visit(node.operand))
        if isinstance(node, ast.BinOp) and type(node.op) in OPS: return OPS[type(node.op)](self.visit(node.left), self.visit(node.right))
        if isinstance(node, ast.BoolOp) and type(node.op) in OPS:
            vals = [self.visit(v) for v in node.values]
            return all(vals) if isinstance(node.op, ast.And) else any(vals)
        if isinstance(node, ast.Compare):
            left = self.visit(node.left); result = True
            for opnode, comparator in zip(node.ops, node.comparators):
                right = self.visit(comparator)
                if type(opnode) not in OPS: raise ValueError("Operator not allowed")
                result = result and OPS[type(opnode)](left, right); left = right
            return result
        raise ValueError("Disallowed expression")

    @staticmethod
    def eval(expr: str, names: Dict[str, Any]):
        return SafeEval(names).visit(ast.parse(expr, mode="eval"))

class Rule:
    __slots__ = ("id","when","action","reason","priority")
    def __init__(self, id: str, when: str, action: str, reason: str, priority: int = 50):
        self.id=id; self.when=when; self.action=action; self.reason=reason; self.priority=priority

class RuleEngine:
    def __init__(self, rules_path: str = "rules/rules.yaml"):
        self.path = pathlib.Path(rules_path); self.mtime = 0.0
        self.rules: List[Rule] = []; self.default_action: str = "APPROVE"; self.load()

    def load(self):
        data = yaml.safe_load(open(self.path, "r", encoding="utf-8")) or {}
        self.default_action = data.get("default_action", "APPROVE")
        self.rules = [Rule(r["id"], r["when"], r["action"], r.get("reason", r["id"]), int(r.get("priority", 50)))
                      for r in data.get("rules", [])]
        self.mtime = self.path.stat().st_mtime

    def maybe_reload(self):
        try:
            m = self.path.stat().st_mtime
            if m > self.mtime: self.load()
        except FileNotFoundError: pass

    def evaluate(self, features: Dict[str, Any]) -> Tuple[str, List[str], List[str]]:
        self.maybe_reload()
        matches = []
        for r in self.rules:
            try:
                if bool(SafeEval.eval(r.when, features)):
                    matches.append((r.priority, r.id, r.action, r.reason))
            except Exception:
                continue
        if not matches: return (self.default_action, [], [])
        matches.sort(reverse=True, key=lambda x: x[0])
        top = matches[0][2]; reasons = [m[3] for m in matches]; ids = [m[1] for m in matches]
        return (top, reasons, ids)
