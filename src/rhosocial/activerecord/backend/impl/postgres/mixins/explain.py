# src/rhosocial/activerecord/backend/impl/postgres/mixins/explain.py
"""PostgreSQL explain feature support implementation."""

from typing import Tuple, TYPE_CHECKING

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError

if TYPE_CHECKING:
    from ....expression.statements.explain import ExplainStatement


class PostgresExplainMixin:
    """PostgreSQL EXPLAIN capability switches and formatter.

    PostgreSQL's ``EXPLAIN ( option [, ...] )`` grammar has accepted ANALYZE,
    VERBOSE, COSTS, BUFFERS, TIMING, SETTINGS, WAL and the TEXT/JSON/XML/YAML
    formats since the option list was introduced, so every switch here is a
    constant rather than a version comparison. TREE and TRADITIONAL belong to
    other engines and PostgreSQL has no such format, so those answer False.
    """

    #: Each member answers for itself; the group declares no master gate.
    __capability_gate__ = False

    def supports_explain_analyze(self) -> bool:
        return True

    def supports_explain_verbose(self) -> bool:
        return True

    def supports_explain_costs(self) -> bool:
        return True

    def supports_explain_buffers(self) -> bool:
        return True

    def supports_explain_timing(self) -> bool:
        return True

    def supports_explain_settings(self) -> bool:
        return True

    def supports_explain_wal(self) -> bool:
        return True

    def supports_explain_format_text(self) -> bool:
        return True

    def supports_explain_format_json(self) -> bool:
        return True

    def supports_explain_format_xml(self) -> bool:
        return True

    def supports_explain_format_yaml(self) -> bool:
        return True

    def supports_explain_format_tree(self) -> bool:
        return False

    def supports_explain_format_traditional(self) -> bool:
        return False

    def _supports_format(self, word: str) -> bool:
        """The capability switch that answers for one EXPLAIN format word."""
        if word == "TEXT":
            return self.supports_explain_format_text()
        if word == "JSON":
            return self.supports_explain_format_json()
        if word == "XML":
            return self.supports_explain_format_xml()
        if word == "YAML":
            return self.supports_explain_format_yaml()
        if word == "TREE":
            return self.supports_explain_format_tree()
        if word == "TRADITIONAL":
            return self.supports_explain_format_traditional()
        return False

    def format_explain_statement(self, expr: "ExplainStatement") -> Tuple[str, tuple]:
        """Format the PostgreSQL EXPLAIN SQL string and return (sql, params).

        PostgreSQL syntax: ``EXPLAIN [ ( option [, ...] ) ] statement``

        Supported options:
        - ``ANALYZE``
        - ``VERBOSE``
        - ``COSTS OFF`` (costs are on by default, so only the off state is written)
        - ``BUFFERS``
        - ``TIMING`` (valid only alongside ANALYZE)
        - ``SETTINGS``
        - ``WAL``
        - ``FORMAT { TEXT | XML | JSON | YAML }``
        - ``QUERY PLAN`` type is silently omitted (plain EXPLAIN is equivalent).

        Raises:
            UnsupportedFeatureError: A requested option has no PostgreSQL
                grammar, judged by the capability switch that answers for it.
                Without the check an unsupported format would be spelled
                ``FORMAT TRADITIONAL`` and rejected by the server instead.
        """
        from rhosocial.activerecord.backend.expression.statements import ExplainType

        statement_sql, statement_params = expr.statement.to_sql()
        options = expr.options
        if options is None:
            return f"EXPLAIN {statement_sql}", statement_params

        opts: list = []
        analyze_requested = options.analyze or options.type == ExplainType.ANALYZE

        if analyze_requested:
            if not self.supports_explain_analyze():
                raise UnsupportedFeatureError(self.name, "EXPLAIN ANALYZE")
            opts.append("ANALYZE")

        if options.format is not None:
            fmt_name = options.format.value.upper()
            if not self._supports_format(fmt_name):
                raise UnsupportedFeatureError(self.name, f"EXPLAIN FORMAT {fmt_name}")
            opts.append(f"FORMAT {fmt_name}")
        elif options.type is not None and options.type == ExplainType.QUERY_PLAN:
            # PostgreSQL has no QUERY PLAN keyword; plain EXPLAIN is equivalent
            pass

        if not options.costs:
            if not self.supports_explain_costs():
                raise UnsupportedFeatureError(self.name, "EXPLAIN COSTS")
            opts.append("COSTS OFF")

        if options.buffers:
            if not self.supports_explain_buffers():
                raise UnsupportedFeatureError(self.name, "EXPLAIN BUFFERS")
            opts.append("BUFFERS")

        if options.timing and analyze_requested:
            if not self.supports_explain_timing():
                raise UnsupportedFeatureError(self.name, "EXPLAIN TIMING")
            opts.append("TIMING ON")

        if options.verbose:
            if not self.supports_explain_verbose():
                raise UnsupportedFeatureError(self.name, "EXPLAIN VERBOSE")
            opts.append("VERBOSE")

        if options.settings:
            if not self.supports_explain_settings():
                raise UnsupportedFeatureError(self.name, "EXPLAIN SETTINGS")
            opts.append("SETTINGS")

        if options.wal:
            if not self.supports_explain_wal():
                raise UnsupportedFeatureError(self.name, "EXPLAIN WAL")
            opts.append("WAL")

        if opts:
            return "EXPLAIN (" + ", ".join(opts) + ") " + statement_sql, statement_params
        return f"EXPLAIN {statement_sql}", statement_params
