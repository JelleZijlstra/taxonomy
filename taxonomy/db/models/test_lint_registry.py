import ast
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, ClassVar, cast

import pytest

from taxonomy.db.models.base import BaseModel, LintConfig, LintResource
from taxonomy.db.models.lint import (
    Lint,
    LintFix,
    LintFixError,
    LintIncomplete,
    add_tag_issue,
    apply_lint_fix,
    count_lint_codes,
    create_related_object_issue,
    field_issue,
    remove_tag_issue,
    replace_tag_issue,
)
from taxonomy.db.models.lint_types import LintIssue


@dataclass(frozen=True)
class FakeIgnore:
    label: str
    comment: str | None = None


@dataclass
class FakeObject:
    id: int
    needs_ignore: bool
    tags: list[FakeIgnore] = field(default_factory=list)
    raises: bool = False
    is_virtual: bool = False
    reload_count: int = 0
    related: Any = None

    def __repr__(self) -> str:
        return f"FakeObject({self.id})"

    def reload(self) -> FakeObject:
        self.reload_count += 1
        return self

    def is_invalid(self) -> bool:
        return False


class FakeModel:
    objects: ClassVar[list[FakeObject]] = []

    @classmethod
    def select_valid(cls) -> list[FakeObject]:
        return cls.objects


class FakeCreatedModel(BaseModel):
    def __repr__(self) -> str:
        return "FakeCreatedModel()"


@dataclass(frozen=True)
class FailingOperation:
    target: Any

    def validate(self) -> bool:
        return True

    def apply(self) -> None:
        raise ValueError("rejected change")


def make_lint(objects: list[FakeObject]) -> Lint[Any]:
    FakeModel.objects = objects

    def get_ignores(obj: FakeObject) -> list[FakeIgnore]:
        return obj.tags

    def add_ignore(obj: FakeObject, label: str, comment: str) -> None:
        obj.tags.append(FakeIgnore(label, comment))

    lint: Lint[Any] = Lint(
        cast(Any, FakeModel), cast(Any, get_ignores), cast(Any, add_ignore)
    )

    @lint.add("problem")
    def check_problem(obj: FakeObject, _cfg: Any) -> list[str]:
        if obj.raises:
            raise ValueError("broken linter")
        if obj.needs_ignore:
            return ["has problem"]
        return []

    return lint


def test_bulk_ignore_dry_run_does_not_mutate(
    capsys: pytest.CaptureFixture[str],
) -> None:
    needs_tag = FakeObject(1, needs_ignore=True)
    clean = FakeObject(2, needs_ignore=False)
    already_ignored = FakeObject(
        3, needs_ignore=True, tags=[FakeIgnore("problem", "earlier review")]
    )
    lint = make_lint([needs_tag, clean, already_ignored])

    plan = lint.add_ignore_lint_to_all("problem", "review later")

    assert [target.obj for target in plan.targets] == [needs_tag]
    assert [target.obj for target in plan.already_ignored] == [already_ignored]
    assert needs_tag.tags == []
    output = capsys.readouterr().out
    assert "WOULD_ADD_IGNORE_LINT object=FakeObject(1)" in output
    assert "Dry run: 1 IgnoreLint tag(s) to add, 1 already present." in output
    assert "No database changes made" in output


def test_bulk_ignore_apply_is_idempotent() -> None:
    obj = FakeObject(1, needs_ignore=True)
    lint = make_lint([obj])

    lint.add_ignore_lint_to_all("problem", "review later", dry_run=False)

    assert obj.tags == [FakeIgnore("problem", "review later")]
    second_plan = lint.add_ignore_lint_to_all("problem", "review later", dry_run=False)
    assert second_plan.targets == ()
    assert len(second_plan.already_ignored) == 1
    assert obj.tags == [FakeIgnore("problem", "review later")]


def test_bulk_ignore_validates_code_and_comment() -> None:
    lint = make_lint([])

    with pytest.raises(ValueError, match="unknown FakeModel lint 'other'"):
        lint.add_ignore_lint_to_all("other", "review later")
    with pytest.raises(ValueError, match="comment is required"):
        lint.add_ignore_lint_to_all("problem", "  ")


def test_duplicate_lint_label_is_rejected() -> None:
    lint = make_lint([])

    with pytest.raises(ValueError, match="duplicate FakeModel lint label 'problem'"):

        @lint.add("problem", disabled=True)
        def check_other_problem(_obj: FakeObject, _cfg: Any) -> list[str]:
            return []


def test_bulk_ignore_finishes_scan_before_writing() -> None:
    first = FakeObject(1, needs_ignore=True)
    second = FakeObject(2, needs_ignore=True, raises=True)
    lint = make_lint([first, second])

    with pytest.raises(RuntimeError, match="broken linter"):
        lint.add_ignore_lint_to_all("problem", "review later", dry_run=False)

    assert first.tags == []


def test_linter_error_preserves_ignore() -> None:
    obj = FakeObject(
        1,
        needs_ignore=True,
        tags=[FakeIgnore("problem", "earlier review")],
        raises=True,
    )
    lint = make_lint([obj])

    messages = list(lint.run(obj, LintConfig(autofix=True, interactive=False)))

    assert (
        [str(message) for message in messages]
        == ["error running problem linter: broken linter"]
    )
    assert obj.tags == [FakeIgnore("problem", "earlier review")]


def test_autofix_error_becomes_non_autofixable_issue() -> None:
    obj = FakeObject(1, needs_ignore=True)
    lint = make_lint([obj])
    lint.linters[0].linter = lambda item, _cfg: [
        LintIssue(
            "change rejected field",
            fix=LintFix((FailingOperation(cast(Any, item)),)),
            subcode="title",
        )
    ]

    (issue,) = lint.run(obj, LintConfig(autofix=True, interactive=False))

    assert isinstance(issue, LintIssue)
    assert issue.fix is None
    assert issue.code == "problem"
    assert issue.subcode == "title"
    assert "autofix failed with ValueError: rejected change" in issue.message
    assert obj.reload_count == 1


def test_unused_ignore_is_removed_with_structured_tag_fix() -> None:
    unused = FakeIgnore("unused", "old suppression")
    obj = FakeObject(1, needs_ignore=False, tags=[unused])
    lint = make_lint([obj])
    applied: list[LintIssue] = []

    assert (
        list(
            lint.run(
                obj,
                LintConfig(
                    autofix=True, interactive=False, fix_callback=applied.append
                ),
            )
        )
        == []
    )

    assert tuple(obj.tags) == ()
    assert len(applied) == 1
    assert applied[0].code == "unused_ignore"


def test_ignored_linter_does_not_receive_autofix() -> None:
    obj = FakeObject(
        1, needs_ignore=True, tags=[FakeIgnore("problem", "earlier review")]
    )
    lint = make_lint([obj])
    received_configs: list[LintConfig] = []
    lint.linters[0].linter = lambda _obj, cfg: received_configs.append(cfg) or [  # type: ignore[func-returns-value]
        "has problem"
    ]

    assert list(lint.run(obj, LintConfig(autofix=True, interactive=True))) == []

    assert received_configs == [LintConfig(autofix=False, interactive=False)]
    assert obj.tags == [FakeIgnore("problem", "earlier review")]


def test_linter_can_skip_virtual_objects_and_preserve_ignore() -> None:
    obj = FakeObject(
        1,
        needs_ignore=True,
        tags=[FakeIgnore("persisted_only", "requires database state")],
        is_virtual=True,
    )
    lint = make_lint([obj])
    calls: list[FakeObject] = []

    @lint.add("persisted_only", skip_virtual=True)
    def check_persisted_only(item: FakeObject, _cfg: Any) -> list[str]:
        calls.append(item)
        return ["has persisted-only problem"]

    messages = list(lint.run(obj, LintConfig(autofix=True, interactive=False)))

    assert [str(message) for message in messages] == ["has problem [problem]"]
    assert calls == []
    assert obj.tags == [FakeIgnore("persisted_only", "requires database state")]


def test_unavailable_resource_skips_linter_and_preserves_ignore() -> None:
    obj = FakeObject(
        1,
        needs_ignore=False,
        tags=[FakeIgnore("slow_problem", "requires a full lint run")],
    )
    lint = make_lint([obj])
    calls: list[FakeObject] = []

    @lint.add("slow_problem", required_resources={LintResource.SLOW})
    def check_slow_problem(item: FakeObject, _cfg: Any) -> list[str]:
        calls.append(item)
        return []

    messages = list(
        lint.run(
            obj,
            LintConfig(
                autofix=True, interactive=False, available_resources=frozenset()
            ),
        )
    )

    assert messages == []
    assert calls == []
    assert obj.tags == [FakeIgnore("slow_problem", "requires a full lint run")]


def test_available_resource_runs_linter_and_cleans_unused_ignore() -> None:
    obj = FakeObject(
        1,
        needs_ignore=False,
        tags=[FakeIgnore("slow_problem", "requires a full lint run")],
    )
    lint = make_lint([obj])
    calls: list[FakeObject] = []

    @lint.add("slow_problem", required_resources={LintResource.SLOW})
    def check_slow_problem(item: FakeObject, _cfg: Any) -> list[str]:
        calls.append(item)
        return []

    messages = list(
        lint.run(
            obj,
            LintConfig(
                autofix=True,
                interactive=False,
                available_resources=frozenset({LintResource.SLOW}),
            ),
        )
    )

    assert messages == []
    assert calls == [obj]
    assert list(obj.tags) == []


def test_missing_optional_resource_runs_partial_lint_and_preserves_ignore() -> None:
    obj = FakeObject(
        1,
        needs_ignore=False,
        tags=[FakeIgnore("partial_problem", "requires the complete check")],
    )
    lint = make_lint([obj])
    calls: list[FakeObject] = []

    @lint.add("partial_problem", optional_resources={LintResource.NETWORK})
    def check_partial_problem(item: FakeObject, _cfg: Any) -> list[str]:
        calls.append(item)
        return []

    messages = list(
        lint.run(
            obj,
            LintConfig(
                autofix=True,
                interactive=False,
                available_resources=frozenset({LintResource.SLOW}),
            ),
        )
    )

    assert messages == []
    assert calls == [obj]
    assert obj.tags == [FakeIgnore("partial_problem", "requires the complete check")]


def test_decorator_adds_code_to_plain_lint_issue() -> None:
    obj = FakeObject(1, needs_ignore=True)
    lint = make_lint([obj])

    (message,) = lint.run(obj, LintConfig(autofix=False, interactive=False))

    assert isinstance(message, LintIssue)
    assert not isinstance(message, str)
    assert message.message == "has problem [problem]"
    assert message.code == "problem"
    assert str(message) == "has problem [problem]"
    assert count_lint_codes([message, "legacy issue"]) == {"problem": 1, "uncoded": 1}


def test_subcode_ignore_suppresses_only_matching_issues_and_fixes() -> None:
    ignore = FakeIgnore("problem:title", "verified title")
    obj = FakeObject(1, needs_ignore=True, tags=[ignore])
    lint = make_lint([obj])
    lint.linters[0].linter = lambda item, _cfg: [
        field_issue("replace title", item, "needs_ignore", new=False, subcode="title"),
        LintIssue("wrong volume", subcode="volume"),
        field_issue("add issue", item, "related", "new", subcode="issue"),
    ]

    (issue,) = lint.run(obj, LintConfig(autofix=True, interactive=False))

    assert isinstance(issue, LintIssue)
    assert issue.code == "problem"
    assert issue.subcode == "volume"
    assert str(issue) == "wrong volume [problem:volume]"
    assert obj.needs_ignore is True
    assert obj.related == "new"
    assert obj.tags == [ignore]


@pytest.mark.parametrize("fix_subcode", ["title", "issue", None])
def test_blanket_ignore_narrows_only_when_all_findings_share_a_subcode(
    fix_subcode: str | None,
) -> None:
    original = FakeIgnore("problem", "verified title")
    obj = FakeObject(1, needs_ignore=True, tags=[original], is_virtual=True)
    lint = make_lint([obj])
    lint.linters[0].linter = lambda item, _cfg: [
        LintIssue("wrong title", subcode="title"),
        LintIssue("alternative title also wrong", subcode="title"),
        field_issue("fill metadata", item, "related", "new", subcode=fix_subcode),
    ]
    preview = list(lint.run(obj, LintConfig(autofix=False, interactive=False)))
    assert [issue.code for issue in preview if isinstance(issue, LintIssue)] == (
        ["narrow_ignore"] if fix_subcode == "title" else []
    )
    assert obj.tags == [original]
    assert obj.related is None

    cfg = LintConfig(autofix=False, structured_autofix=True, interactive=False)
    assert list(lint.run(obj, cfg)) == []
    assert tuple(obj.tags) == (
        (
            FakeIgnore("problem:title", "verified title")
            if fix_subcode == "title"
            else original
        ),
    )
    assert obj.related is None
    assert list(lint.run(obj, cfg)) == []


@pytest.mark.parametrize(
    "other", [LintIssue("different volume", subcode="volume"), "unknown difference"]
)
def test_required_subcode_reports_ambiguous_or_uncoded_legacy_ignore(
    other: LintIssue | str,
) -> None:
    original = FakeIgnore("provider", "reviewed some provider data")
    obj = FakeObject(1, needs_ignore=False, tags=[original])
    lint = make_lint([obj])

    @lint.add("provider", requires_subcode=True)
    def provider(_obj: FakeObject, _cfg: LintConfig) -> list[LintIssue | str]:
        return [LintIssue("different title", subcode="title"), other]

    (issue,) = lint.run(obj, LintConfig(autofix=True, interactive=False))

    assert isinstance(issue, LintIssue)
    assert issue.code == "ignore_requires_subcode"
    assert "requires a subcode" in issue.message
    assert "provider:title" in issue.message
    assert obj.tags == [original]


def test_partial_or_disabled_lint_preserves_subcode_ignores() -> None:
    tags: list[FakeIgnore] = [
        FakeIgnore("partial"),
        FakeIgnore("partial:volume"),
        FakeIgnore("disabled:title"),
    ]
    obj = FakeObject(1, needs_ignore=False, tags=tags.copy())
    lint = make_lint([obj])

    @lint.add(
        "partial", optional_resources={LintResource.NETWORK}, requires_subcode=True
    )
    def partial(_obj: FakeObject, _cfg: LintConfig) -> list[LintIssue]:
        return [LintIssue("bad title", subcode="title")]

    @lint.add("disabled", disabled=True)
    def disabled(_obj: FakeObject, _cfg: LintConfig) -> list[LintIssue]:
        return []

    cfg = LintConfig(autofix=True, interactive=False, available_resources=frozenset())
    assert list(lint.run(obj, cfg)) == []
    assert obj.tags == tags


def test_bulk_ignore_accepts_a_specific_subcode() -> None:
    title = FakeObject(1, needs_ignore=True)
    volume = FakeObject(2, needs_ignore=False)
    lint = make_lint([title, volume])

    @lint.add("provider", requires_subcode=True)
    def provider(item: FakeObject, _cfg: LintConfig) -> list[LintIssue]:
        return [
            LintIssue(
                "different metadata", subcode="title" if item.needs_ignore else "volume"
            )
        ]

    with pytest.raises(ValueError, match="requires a subcode"):
        lint.add_ignore_lint_to_all("provider", "reviewed")
    plan = lint.add_ignore_lint_to_all("provider:title", "reviewed", dry_run=False)
    assert [target.obj for target in plan.targets] == [title]
    assert title.tags == [FakeIgnore("provider:title", "reviewed")]
    assert volume.tags == []
    assert lint.is_ignoring_lint(title, "provider:title")
    assert not lint.is_ignoring_lint(title, "provider")


def test_partial_check_preserves_ignores_and_reports_observed_subcodes() -> None:
    blanket = FakeIgnore("provider", "earlier review")
    scoped = FakeIgnore("provider:volume", "verified volume")
    obj = FakeObject(1, needs_ignore=False, tags=[blanket, scoped])
    lint = make_lint([obj])

    @lint.add("provider", requires_subcode=True)
    def provider(_obj: FakeObject, _cfg: LintConfig) -> Iterator[LintIssue]:
        yield LintIssue("different title", subcode="title")
        raise LintIncomplete

    assert list(lint.run(obj, LintConfig(autofix=True, interactive=False))) == []
    assert obj.tags == [blanket, scoped]
    obj.tags.remove(blanket)
    (issue,) = lint.run(obj, LintConfig(autofix=True, interactive=False))
    assert str(issue) == "different title [provider:title]"
    assert obj.tags == [scoped]
    plan = lint.add_ignore_lint_to_all("provider:title", "reviewed")
    assert [target.obj for target in plan.targets] == [obj]


def test_structured_autofix_only_changes_virtual_objects() -> None:
    virtual = FakeObject(1, needs_ignore=True, is_virtual=True)
    persisted = FakeObject(2, needs_ignore=True)
    lint = make_lint([virtual, persisted])
    lint.linters[0].linter = lambda obj, _cfg: [
        field_issue("clear problem", cast(Any, obj), "needs_ignore", new=False)
    ]
    applied: list[Any] = []
    cfg = LintConfig(
        autofix=False,
        structured_autofix=True,
        fix_callback=applied.append,
        interactive=False,
    )

    assert list(lint.run(virtual, cfg)) == []
    assert virtual.needs_ignore is False
    assert len(applied) == 1
    assert applied[0].code == "problem"

    (unresolved,) = lint.run(persisted, cfg)
    assert persisted.needs_ignore is True
    assert isinstance(unresolved, LintIssue)
    assert unresolved.code == "problem"


def _apply_issue(issue: LintIssue) -> bool:
    assert issue.fix is not None
    return issue.fix.apply()


def test_tag_operations_preserve_intervening_unrelated_edits() -> None:
    first = FakeIgnore("first", "")
    second = FakeIgnore("second", "")
    added = FakeIgnore("added", "")
    external = FakeIgnore("external", "")
    obj = FakeObject(1, needs_ignore=False, tags=[first, second])
    add_issue = add_tag_issue("add tag", cast(Any, obj), added)
    remove_issue = remove_tag_issue("remove tag", cast(Any, obj), first)

    obj.tags.append(external)

    assert _apply_issue(add_issue) is True
    assert _apply_issue(remove_issue) is True
    assert tuple(obj.tags) == (second, external, added)


def test_tag_operations_are_idempotent() -> None:
    tag = FakeIgnore("tag", "")
    obj = FakeObject(1, needs_ignore=False)
    add_issue = add_tag_issue("add tag", cast(Any, obj), tag)
    remove_issue = remove_tag_issue("remove tag", cast(Any, obj), tag)

    assert _apply_issue(add_issue) is True
    assert _apply_issue(add_issue) is False
    assert _apply_issue(remove_issue) is True
    assert _apply_issue(remove_issue) is False
    assert tuple(obj.tags) == ()


def test_replace_tag_preserves_other_tags_and_removes_duplicates() -> None:
    old = FakeIgnore("old", "")
    new = FakeIgnore("new", "")
    other = FakeIgnore("other", "")
    obj = FakeObject(1, needs_ignore=False, tags=[old, other, old])
    issue = replace_tag_issue("replace tag", cast(Any, obj), old, new)

    assert _apply_issue(issue) is True
    assert tuple(obj.tags) == (new, other, new)
    assert _apply_issue(issue) is False


def test_replace_tag_fails_when_neither_precondition_nor_postcondition_holds() -> None:
    old = FakeIgnore("old", "")
    new = FakeIgnore("new", "")
    obj = FakeObject(1, needs_ignore=False, tags=[old])
    issue = replace_tag_issue("replace tag", cast(Any, obj), old, new)
    obj.tags = [FakeIgnore("external", "")]

    with pytest.raises(LintFixError, match="is no longer present"):
        _apply_issue(issue)


def test_create_related_object_is_guarded_and_idempotent() -> None:
    target = FakeObject(1, needs_ignore=False, is_virtual=True)
    target.related = None
    created = object.__new__(FakeCreatedModel)
    issue = create_related_object_issue(
        "create related", cast(Any, target), "related", lambda: created
    )

    assert issue.fix is not None
    assert issue.fix.is_virtual_safe is False
    assert issue.fix.apply() is True
    assert target.related is created
    assert issue.fix.apply() is False


def test_create_related_object_rejects_intervening_relationship_edit() -> None:
    target = FakeObject(1, needs_ignore=False)
    target.related = None
    issue = create_related_object_issue(
        "create related",
        cast(Any, target),
        "related",
        lambda: object.__new__(FakeCreatedModel),
    )
    target.related = object.__new__(FakeCreatedModel)

    with pytest.raises(LintFixError, match="changed from None"):
        _apply_issue(issue)


def test_create_related_object_is_not_applied_by_virtual_lint() -> None:
    target = FakeObject(1, needs_ignore=False, is_virtual=True)
    creator_calls = 0

    def create() -> BaseModel:
        nonlocal creator_calls
        creator_calls += 1
        return object.__new__(FakeCreatedModel)

    issue = create_related_object_issue(
        "create related", cast(Any, target), "related", create
    )

    changed, remaining = apply_lint_fix(
        issue, LintConfig(autofix=False, structured_autofix=True, interactive=False)
    )

    assert changed is False
    assert remaining is issue
    assert creator_calls == 0
    assert target.related is None


def test_duplicate_finder_can_return_structured_fix() -> None:
    first = FakeObject(1, needs_ignore=True, is_virtual=True)
    second = FakeObject(2, needs_ignore=True, is_virtual=True)
    lint = make_lint([first, second])

    @lint.add_duplicate_finder(
        "duplicate",
        fixer=lambda _key, obj, _others: field_issue(
            "clear duplicate", cast(Any, obj), "needs_ignore", new=False
        ),
    )
    def duplicate_key(_obj: FakeObject) -> str:
        return "same"

    issues = list(duplicate_key.linter(cast(Any, second), LintConfig(autofix=False)))

    assert len(issues) == 1
    assert isinstance(issues[0], LintIssue)
    assert issues[0].fix is not None
    assert issues[0].fix.apply() is True
    assert second.needs_ignore is False


def test_multi_duplicate_finder_checks_each_key() -> None:
    first = FakeObject(1, needs_ignore=True, is_virtual=True)
    second = FakeObject(2, needs_ignore=True, is_virtual=True)
    lint = make_lint([first, second])

    @lint.add_multi_duplicate_finder("duplicate")
    def duplicate_keys(obj: FakeObject) -> tuple[str, ...]:
        if obj.id == 1:
            return ("shared", "first-only")
        return ("shared", "second-only")

    issues = list(duplicate_keys.linter(cast(Any, second), LintConfig(autofix=False)))

    assert issues == ["Duplicate of [FakeObject(1)] (key 'shared')"]


def test_already_satisfied_tag_fix_does_not_call_fix_callback() -> None:
    obj = FakeObject(1, needs_ignore=False, is_virtual=True)
    lint = make_lint([obj])
    tag = FakeIgnore("extra", "")
    lint.linters[0].linter = lambda item, _cfg: [
        add_tag_issue("add tag", cast(Any, item), tag),
        add_tag_issue("add tag again", cast(Any, item), tag),
    ]
    applied: list[LintIssue] = []
    cfg = LintConfig(
        autofix=False,
        structured_autofix=True,
        fix_callback=applied.append,
        interactive=False,
    )

    assert list(lint.linters[0](obj, cfg)) == []
    assert tuple(obj.tags) == (tag,)
    assert len(applied) == 1


_LEGACY_AUTOFIX_BRANCHES: dict[tuple[str, str], str] = {}


def test_legacy_autofix_branches_are_explicitly_allowlisted() -> None:
    """Keep model lints on structured fixes unless an operation is unsupported."""
    models_dir = Path(__file__).parent
    paths = [
        models_dir / "base.py",
        models_dir / "lint.py",
        *models_dir.glob("*/lint.py"),
        models_dir / "name/page.py",
    ]
    actual: set[tuple[str, str]] = set()
    for path in paths:
        tree = ast.parse(path.read_text())
        parents = {
            child: parent
            for parent in ast.walk(tree)
            for child in ast.iter_child_nodes(parent)
        }
        for node in ast.walk(tree):
            if not (
                isinstance(node, ast.Attribute)
                and node.attr == "autofix"
                and isinstance(node.value, ast.Name)
                and node.value.id == "cfg"
            ):
                continue
            parent = parents.get(node)
            while parent is not None and not isinstance(
                parent, (ast.FunctionDef, ast.AsyncFunctionDef)
            ):
                parent = parents.get(parent)
            assert isinstance(parent, (ast.FunctionDef, ast.AsyncFunctionDef))
            branch = (str(path.relative_to(models_dir)), parent.name)
            if branch in {
                ("lint.py", "apply_lint_fix"),
                ("lint.py", "report_lint_fix"),
            }:
                # This is the central structured-fix consumer, not a lint rule.
                continue
            actual.add(branch)

    assert actual == set(_LEGACY_AUTOFIX_BRANCHES), {
        branch: _LEGACY_AUTOFIX_BRANCHES.get(
            branch, "unsupported reason not documented"
        )
        for branch in actual | set(_LEGACY_AUTOFIX_BRANCHES)
        if branch not in actual or branch not in _LEGACY_AUTOFIX_BRANCHES
    }


def test_duplicate_pair_filter_does_not_make_transitive_matches() -> None:
    objects = [FakeObject(i, needs_ignore=True, is_virtual=True) for i in range(1, 4)]
    lint = make_lint(objects)
    issues = {1: "one", 2: "two", 3: None}

    @lint.add_duplicate_finder(
        "duplicate",
        matches=lambda a, b: not issues[a.id]
        or not issues[b.id]
        or issues[a.id] == issues[b.id],
    )
    def key(obj: FakeObject) -> str:
        return "same"

    cfg = LintConfig(autofix=False)
    assert list(key.linter(cast(Any, objects[0]), cfg)) == []
    assert list(key.linter(cast(Any, objects[1]), cfg)) == []
    assert list(key.linter(cast(Any, objects[2]), cfg)) == [
        "Duplicate of [FakeObject(1), FakeObject(2)] (key 'same')"
    ]
    issues[3] = "one"
    assert list(key.linter(cast(Any, objects[2]), cfg)) == [
        "Duplicate of [FakeObject(1)] (key 'same')"
    ]
