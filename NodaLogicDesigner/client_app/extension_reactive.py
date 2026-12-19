"""Reactive calculations for user-owned extension documents.

This module intentionally does not touch the configuration Reactive registry.
It calculates against detached document data; callers decide how to commit it.
"""
from __future__ import annotations

from typing import Any
import reactive
from .nodascript import NodaScriptEngine

FORMULAS = '_extension_reactive_formulas'
ASYNC = '_extension_reactive_async'
SCOPE = '__client_extensions__'


def calculate(documents: dict[tuple[str, str], dict[str, Any]], roots: set[tuple[str, str]] | None = None) -> dict[tuple[str, str, str], Any]:
    """Calculate an entire detached graph, rejecting cycles before committing."""
    states: dict[tuple[str, str, str], int] = {}
    changed: dict[tuple[str, str, str], Any] = {}

    def value(cls: str, node_id: str, field: str):
        doc = documents.get((cls, node_id))
        if doc is None:
            raise ValueError(f'Referenced node is not available: {cls}${node_id}')
        cell = (cls, node_id, field)
        formulas = doc.get(FORMULAS)
        formulas = formulas if isinstance(formulas, dict) else {}
        formula = formulas.get(field)
        if not isinstance(formula, str) or not formula.strip():
            return doc.get(field)
        state = states.get(cell, 0)
        if state == 1:
            raise ValueError(f'Circular reactive dependency: {cls}${node_id}@{field}')
        if state == 2:
            return doc.get(field)
        states[cell] = 1
        ref = reactive.CellRef(SCOPE, cls, node_id, field)
        compiled = reactive.compile_formula(formula, ref)
        engine = NodaScriptEngine()

        def resolve(uid, dep_field):
            parts = str(uid).split('$')
            if len(parts) != 3 or parts[0] != SCOPE:
                raise ValueError('Invalid extension Reactive reference')
            return value(parts[1], parts[2], str(dep_field))

        engine.register('__reactive_ref__', resolve)
        code = str(compiled['code'])
        result = engine.get(('return ' if compiled['mode'] == 'expression' else '') + code, {})
        if doc.get(field) != result:
            doc[field] = result
            changed[cell] = result
        states[cell] = 2
        return result

    targets = set()
    reverse = {}
    for (cls, node_id), doc in documents.items():
        formulas = doc.get(FORMULAS)
        if not isinstance(formulas, dict):
            continue
        for field, formula in formulas.items():
            if not isinstance(field, str) or not isinstance(formula, str) or not formula.strip():
                continue
            cell = (cls, node_id, field)
            if roots is None or (cls, node_id) in roots:
                targets.add(cell)
            if roots is not None:
                try:
                    deps = reactive.compile_formula(formula, reactive.CellRef(SCOPE, cls, node_id, field))['dependencies']
                    for dep in deps:
                        reverse.setdefault((dep.class_name, dep.node_id, dep.field), set()).add(cell)
                        if (dep.class_name, dep.node_id) in roots:
                            targets.add(cell)
                except Exception:
                    # A broken unrelated definition must not block saving this document.
                    continue
    pending = list(targets)
    while pending:
        for target in reverse.get(pending.pop(), ()):
            if target not in targets:
                targets.add(target)
                pending.append(target)
    for cls, node_id, field in sorted(targets):
        value(cls, node_id, field)
    return changed
