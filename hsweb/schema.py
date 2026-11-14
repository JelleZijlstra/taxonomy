import base64
import enum
import re
from collections.abc import Callable
from itertools import islice
from typing import TYPE_CHECKING, Any, TypeVar
from urllib.parse import urlencode

import clirm
import graphene
import typing_inspect
from graphene import (
    ID,
    Boolean,
    Enum,
    Field,
    Int,
    Interface,
    List,
    Mutation,
    NonNull,
    ObjectType,
    ResolveInfo,
    Schema,
    String,
)
from graphene.relay import Connection, ConnectionField, Node
from graphene.utils.str_converters import to_snake_case

from taxonomy.adt import ADT, unwrap_type
from taxonomy.apis.plss import BLM_BASE_URL
from taxonomy.config import get_options
from taxonomy.db import coordinate_lint, models
from taxonomy.db.constants import CommentKind, RegionKind
from taxonomy.db.derived_data import DerivedField
from taxonomy.db.models import (
    Article,
    CitationGroup,
    ClassificationEntry,
    IssueDate,
    Location,
    Name,
    NameComment,
    Period,
    Person,
    Region,
    Taxon,
)
from taxonomy.db.models.base import ADTField, BaseModel, TextField, TextOrNullField

from .render import CALL_SIGN_TO_MODEL, DOCS_ROOT, render_markdown, render_plain_text

T = TypeVar("T")

if TYPE_CHECKING:

    def cache(obj: T, /) -> T:
        return obj

else:
    from functools import cache

TYPE_TO_GRAPHENE = {str: String, bool: Boolean, int: Int}
TYPES: list[ObjectType] = []
_ADT_MEMBER_GRAPHQL_OWNERS: dict[str, tuple[type[BaseModel], type[ADT], object]] = {}


class Model(Interface):
    oid = Int(required=True)
    call_sign = String(required=True)
    page_title = String(required=True)
    redirect_url = String(required=False)
    model_cls = Field(lambda: ModelCls, required=True)


@cache
def make_enum(python_enum: type[enum.Enum]) -> type[Enum]:
    return Enum.from_enum(python_enum)


def build_graphene_field_from_adt_arg(typ: object, *, is_required: bool) -> Field:
    typ = unwrap_type(typ)
    assert isinstance(typ, type), f"expected a type, got {typ}"
    if typ is str:
        graphene_type = String
    elif typ is int:
        graphene_type = Int
    elif typ is bool:
        graphene_type = Boolean
    elif typ is float:
        graphene_type = graphene.Float
    elif issubclass(typ, BaseModel):
        graphene_type = lambda: build_object_type_from_model(typ)
    elif issubclass(typ, enum.Enum):
        graphene_type = make_enum(typ)
    else:
        assert False, f"failed to translate {typ}"
    if is_required:
        graphene_type = NonNull(graphene_type)
    return Field(graphene_type)


def get_adt_member_graphql_name(model_cls: type[BaseModel], adt: object) -> str:
    if isinstance(adt, type):
        member_name = adt.__name__
    else:
        member_name = type(adt).__name__
    graphql_name = f"{member_name}{model_cls.call_sign}"
    if re.fullmatch(r"[_A-Za-z][_0-9A-Za-z]*", graphql_name) is None:
        raise ValueError(
            f"invalid GraphQL name {graphql_name!r} for {model_cls.__name__} tag "
            f"{member_name}"
        )
    return graphql_name


def get_openstreetmap_url(latitude: str | None, longitude: str | None) -> str | None:
    if latitude is None or longitude is None:
        return None
    extent = coordinate_lint.make_extent(latitude, longitude)
    if extent is None:
        return None
    return extent.openstreetmap_url


def coordinate_url_resolver(parent: ObjectType, info: ResolveInfo) -> str | None:
    return get_openstreetmap_url(
        getattr(parent, "latitude", None), getattr(parent, "longitude", None)
    )


def get_plss_map_url(latitude: str | None, longitude: str | None) -> str | None:
    if latitude is None or longitude is None:
        return None
    extent = coordinate_lint.make_extent(latitude, longitude)
    if extent is None:
        return None
    params = {"url": BLM_BASE_URL, "mapOnly": "true"}
    if extent.point is not None:
        params["center"] = f"{extent.point.longitude},{extent.point.latitude}"
        params["level"] = "15"
    else:
        params["extent"] = (
            f"{extent.longitude.minimum},{extent.latitude.minimum},"
            f"{extent.longitude.maximum},{extent.latitude.maximum}"
        )
    return "https://www.arcgis.com/apps/mapviewer/index.html?" + urlencode(params)


@cache
def build_adt_member(
    model_cls: type[BaseModel], adt_cls: type[ADT], adt: type[ADT] | ADT
) -> type[ObjectType]:
    namespace = {}
    for name, typ in adt._attributes.items():
        if name == "osm_id":
            # OSM identifiers exceed GraphQL's 32-bit Int range. ID also preserves
            # their exact value when consumed by JavaScript clients.
            graphene_field = Field(ID, required=name in adt.__required_attrs__)
        else:
            graphene_field = build_graphene_field_from_adt_arg(
                typ, is_required=name in adt.__required_attrs__
            )
        if graphene_field is not None:
            namespace[name] = graphene_field
    if {"latitude", "longitude"} <= adt._attributes.keys():
        namespace["openstreetmap_url"] = Field(
            String, required=False, resolver=coordinate_url_resolver
        )

    class Meta:
        interfaces = (build_adt_interface(adt_cls),)

    namespace["Meta"] = Meta

    graphql_name = get_adt_member_graphql_name(model_cls, adt)
    owner = (model_cls, adt_cls, adt)
    if previous_owner := _ADT_MEMBER_GRAPHQL_OWNERS.get(graphql_name):
        if previous_owner != owner:
            raise ValueError(
                f"GraphQL tag type name {graphql_name!r} is shared by "
                f"{previous_owner!r} and {owner!r}"
            )
    else:
        _ADT_MEMBER_GRAPHQL_OWNERS[graphql_name] = owner
    return type(graphql_name, (ObjectType,), namespace)


@cache
def build_adt_interface(adt_cls: type[ADT]) -> type[Interface]:
    # These interfaces are empty, but graphene complains if we actually leave it empty
    return type(
        adt_cls.__name__, (Interface,), {"__ignored": Field(ID, required=False)}
    )


@cache
def build_adt(model_cls: type[BaseModel], adt_cls: type[ADT]) -> type[Interface]:
    interface = build_adt_interface(adt_cls)
    for member in adt_cls._tag_to_member.values():
        TYPES.append(build_adt_member(model_cls, adt_cls, member))
    return interface


def translate_adt_arg(arg: Any, attr_name: str) -> Any:
    if isinstance(arg, BaseModel):
        return build_object_type_from_model(type(arg))(id=arg.id, oid=arg.id)
    elif attr_name in ("comment", "text") and isinstance(arg, str):
        return render_markdown(arg)
    elif isinstance(arg, str):
        return render_plain_text(arg)
    else:
        return arg


def build_graphene_field(
    model_cls: type[BaseModel], name: str, clirm_field: clirm.Field
) -> Field:
    if issubclass(clirm_field.type_object, enum.Enum):
        return Field(
            make_enum(clirm_field.type_object),
            required=not clirm_field.allow_none,
            resolver=lambda parent, info: getattr(
                get_model(model_cls, parent, info), name
            ),
        )
    elif issubclass(clirm_field.type_object, BaseModel):
        call_sign = getattr(model_cls, name).type_object.call_sign

        def fk_resolver(parent: ObjectType, info: ResolveInfo) -> ObjectType | None:
            model = get_model(model_cls, parent, info)
            oid = getattr(model_cls, name).get_raw(model)
            if oid is None:
                return None
            key = (call_sign, oid)
            cache = info.context["request"]
            if key in cache:
                foreign_model = cache[key]
            else:
                foreign_model = getattr(model, name)
                if foreign_model is None:
                    return None
                cache[key] = foreign_model
            return build_object_type_from_model(clirm_field.type_object)(
                id=foreign_model.id, oid=foreign_model.id
            )

        return Field(
            lambda: build_object_type_from_model(clirm_field.type_object),
            required=not clirm_field.allow_none,
            resolver=fk_resolver,
        )
    elif isinstance(clirm_field, ADTField):
        adt_cls = clirm_field.adt_type

        def adt_resolver(parent: ObjectType, info: ResolveInfo) -> list[ObjectType]:
            model = get_model(model_cls, parent, info)
            adts = getattr(model, name)
            if not adts:
                return []
            out = []
            for adt in adts:
                if not adt._has_args:
                    graphene_cls = build_adt_member(model_cls, adt_cls, adt)
                    out.append(graphene_cls())
                else:
                    graphene_cls = build_adt_member(model_cls, adt_cls, type(adt))
                    out.append(
                        graphene_cls(
                            **{
                                key: translate_adt_arg(value, key)
                                for key, value in adt.__dict__.items()
                            }
                        )
                    )
            return out

        return List(
            NonNull(build_adt(model_cls, adt_cls)), required=True, resolver=adt_resolver
        )
    elif (
        isinstance(clirm_field, (TextField, TextOrNullField))
        or name in model_cls.markdown_fields
    ):

        def md_resolver(parent: ObjectType, info: ResolveInfo) -> str | None:
            value = getattr(get_model(model_cls, parent, info), name)
            if value is None:
                return None
            return render_markdown(value)

        return Field(String, required=not clirm_field.allow_none, resolver=md_resolver)
    elif clirm_field.type_object is str:

        def str_resolver(parent: ObjectType, info: ResolveInfo) -> str | None:
            value = getattr(get_model(model_cls, parent, info), name)
            if value is None:
                return None
            return render_plain_text(value)

        return Field(String, required=not clirm_field.allow_none, resolver=str_resolver)
    elif clirm_field.type_object is int:
        return Field(
            Int,
            required=not clirm_field.allow_none,
            resolver=lambda parent, info: getattr(
                get_model(model_cls, parent, info), name
            ),
        )
    elif clirm_field.type_object is bool:
        return Field(
            Boolean,
            required=not clirm_field.allow_none,
            resolver=lambda parent, info: getattr(
                get_model(model_cls, parent, info), name
            ),
        )
    else:
        assert (
            False
        ), f"failed to translate {clirm_field} with type {clirm_field.type_object}"


def get_model(model_cls: type[BaseModel], parent: Any, info: ResolveInfo) -> BaseModel:
    cache = info.context["request"]
    key = (model_cls.call_sign, parent.oid)
    if key not in cache:
        obj = model_cls(parent.oid)
        if obj.is_invalid() and not obj.get_redirect_target():
            raise ValueError(f"No {model_cls} with id {obj.id}")
        cache[key] = obj
    return cache[key]


@cache
def build_connection(object_type: type[ObjectType]) -> type[Connection]:
    class Meta:
        node = object_type

    return type(f"{object_type.__name__}Connection", (Connection,), {"Meta": Meta})


def build_reverse_rel_count_field(
    model_cls: type[BaseModel], name: str, clirm_field: clirm.Field
) -> Field:
    def resolver(parent: ObjectType, info: ResolveInfo) -> list[ObjectType]:
        model = get_model(model_cls, parent, info)
        query = getattr(model, name)
        return query.count()

    return Int(required=True, resolver=resolver)


def _get_locations(
    parent: ObjectType, info: ResolveInfo, first: int = 10, after: str | None = None
) -> Any:
    model = get_model(Period, parent, info)
    query = (
        Location.select_valid()
        .filter((Location.min_period == model) | (Location.max_period == model))
        .order_by(getattr(Location, Location.label_field))
    )
    if after:
        offset = int(base64.b64decode(after).split(b":")[1]) + 1
        query = query.limit(first + offset + 1)
    else:
        query = query.limit(first + 1)
    return query


def locations_resolver(
    parent: ObjectType, info: ResolveInfo, first: int = 10, after: str | None = None
) -> list[ObjectType]:
    object_type = build_object_type_from_model(Location)
    query = _get_locations(parent, info, first, after)
    cache = info.context["request"]
    ret = []
    for obj in query:
        ret.append(object_type(id=obj.id, oid=obj.id))
        cache[(Location.call_sign, obj.id)] = obj
    return ret


def _get_aliases(
    parent: ObjectType, info: ResolveInfo, first: int = 10, after: str | None = None
) -> Any:
    model = get_model(Person, parent, info)
    query = model.get_aliases()
    if after:
        offset = int(base64.b64decode(after).split(b":")[1]) + 1
        query = query.limit(first + offset + 1)
    else:
        query = query.limit(first + 1)
    return query


def person_aliases_resolver(
    parent: ObjectType, info: ResolveInfo, first: int = 10, after: str | None = None
) -> list[ObjectType]:
    object_type = build_object_type_from_model(Person)
    query = _get_aliases(parent, info, first, after)
    cache = info.context["request"]
    ret = []
    for obj in query:
        ret.append(object_type(id=obj.id, oid=obj.id))
        cache[(Person.call_sign, obj.id)] = obj
    return ret


def num_aliases_resolver(parent: ObjectType, info: ResolveInfo) -> list[ObjectType]:
    model = get_model(Person, parent, info)
    return model.get_aliases().count()


def _get_names_missing_field(
    parent: ObjectType,
    info: ResolveInfo,
    field: str,
    first: int = 10,
    after: str | None = None,
) -> Any:
    model = get_model(Taxon, parent, info)
    query = model.names_missing_field_lazy(field)
    if after:
        offset = int(base64.b64decode(after).split(b":")[1]) + 1
        limit = first + offset + 1
    else:
        limit = first + 1
    return islice(query, limit)


def names_missing_field_resolver(
    parent: ObjectType,
    info: ResolveInfo,
    field: str,
    first: int = 10,
    after: str | None = None,
) -> list[ObjectType]:
    object_type = build_object_type_from_model(Name)
    query = _get_names_missing_field(parent, info, field, first, after)
    cache = info.context["request"]
    ret = []
    for obj in query:
        ret.append(object_type(id=obj.id, oid=obj.id))
        cache[(Name.call_sign, obj.id)] = obj
    return ret


def num_names_missing_field_resolver(
    parent: ObjectType, info: ResolveInfo, field: str
) -> int:
    model = get_model(Taxon, parent, info)
    return len(model.names_missing_field(field))


def num_locations_resolver(
    parent: ObjectType, info: ResolveInfo, first: int = 10, after: str | None = None
) -> int:
    model = get_model(Period, parent, info)
    query = Location.select_valid().filter(
        (Location.min_period == model) | (Location.max_period == model)
    )
    return query.count()


def numeric_year_resolver_name(parent: ObjectType, info: ResolveInfo) -> int | None:
    model = get_model(Name, parent, info)
    assert isinstance(model, Name)
    return model.valid_numeric_year()


def variant_base_id_resolver_name(parent: ObjectType, info: ResolveInfo) -> int:
    model = get_model(Name, parent, info)
    assert isinstance(model, Name)
    return model.resolve_variant().id


def numeric_year_resolver_article(parent: ObjectType, info: ResolveInfo) -> int | None:
    model = get_model(Article, parent, info)
    assert isinstance(model, Article)
    return model.valid_numeric_year()


def build_reverse_rel_field(
    model_cls: type[BaseModel], name: str, clirm_field: clirm.Field
) -> Field:
    foreign_model = clirm_field.model_cls
    call_sign = foreign_model.call_sign

    if hasattr(foreign_model, "label_field"):
        label_field = getattr(foreign_model, foreign_model.label_field)

        def apply_ordering(query: Any) -> Any:
            return query.order_by(label_field)

    else:

        def apply_ordering(query: Any) -> Any:
            return query

    def resolver(
        parent: ObjectType, info: ResolveInfo, first: int = 10, after: str | None = None
    ) -> list[ObjectType]:
        model = get_model(model_cls, parent, info)
        object_type = build_object_type_from_model(foreign_model)
        query = apply_ordering(getattr(model, name))
        query = query.limit(first + _decode_after(after) + 1)
        query = foreign_model.add_validity_check(query)
        if foreign_model is NameComment:
            query = query.filter(
                NameComment.kind.is_not_in(
                    (CommentKind.structured_quote, CommentKind.automatic_change)
                )
            )
        cache = info.context["request"]
        ret = []
        for obj in query:
            ret.append(object_type(id=obj.id, oid=obj.id))
            cache[(call_sign, obj.id)] = obj
        return ret

    return ConnectionField(
        lambda: build_connection(build_object_type_from_model(foreign_model)),
        resolver=resolver,
    )


def _decode_after(after: str | None) -> int:
    if after:
        return int(base64.b64decode(after).split(b":")[1]) + 1
    else:
        return 0


def make_connection(model_cls: type[BaseModel]) -> Callable[[], type[Connection]]:
    return lambda: build_connection(build_object_type_from_model(model_cls))


def get_region_path(region: Region) -> list[Region]:
    """Return the enclosing geographic regions, ending at the country."""
    path = []
    current: Region | None = region
    while current is not None and current.kind is not RegionKind.planet:
        path.append(current)
        if current.kind is RegionKind.country:
            break
        current = current.parent
    return path


def location_region_path_resolver(
    parent: ObjectType, info: ResolveInfo
) -> list[ObjectType]:
    location = get_model(Location, parent, info)
    object_type = build_object_type_from_model(Region)
    cache = info.context["request"]
    regions = get_region_path(location.region)
    for region in regions:
        cache[(Region.call_sign, region.id)] = region
    return [object_type(id=region.id, oid=region.id) for region in regions]


def location_coordinate_url_resolver(
    parent: ObjectType, info: ResolveInfo
) -> str | None:
    location = get_model(Location, parent, info)
    return get_openstreetmap_url(location.latitude, location.longitude)


def location_plss_map_url_resolver(parent: ObjectType, info: ResolveInfo) -> str | None:
    location = get_model(Location, parent, info)
    return get_plss_map_url(location.latitude, location.longitude)


def issue_date_gregorian_resolver(parent: ObjectType, info: ResolveInfo) -> str | None:
    issue_date = get_model(IssueDate, parent, info)
    try:
        return issue_date.get_gregorian_date()
    except ValueError:
        return None


def issue_date_sort_key(issue_date: IssueDate) -> tuple[str, int]:
    try:
        date = issue_date.get_gregorian_date()
    except ValueError:
        date = issue_date.date
    return date, issue_date.id


def citation_group_issue_dates_resolver(
    parent: ObjectType, info: ResolveInfo, first: int = 100, after: str | None = None
) -> list[ObjectType]:
    citation_group = get_model(CitationGroup, parent, info)
    issue_dates = sorted(citation_group.issue_date_set, key=issue_date_sort_key)
    object_type = build_object_type_from_model(IssueDate)
    # Graphene applies the cursor offset to this prefix, as for other connections.
    page = issue_dates[: first + _decode_after(after) + 1]
    cache = info.context["request"]
    for issue_date in page:
        cache[(IssueDate.call_sign, issue_date.id)] = issue_date
    return [object_type(id=date.id, oid=date.id) for date in page]


CUSTOM_FIELDS = {
    CitationGroup: {
        "issue_date_set": ConnectionField(
            make_connection(IssueDate), resolver=citation_group_issue_dates_resolver
        )
    },
    IssueDate: {
        "gregorian_date": Field(
            String, required=False, resolver=issue_date_gregorian_resolver
        )
    },
    Location: {
        "region_path": List(
            NonNull(lambda: build_object_type_from_model(Region)),
            required=True,
            resolver=location_region_path_resolver,
        ),
        "openstreetmap_url": Field(
            String, required=False, resolver=location_coordinate_url_resolver
        ),
        "plss_map_url": Field(
            String, required=False, resolver=location_plss_map_url_resolver
        ),
    },
    Period: {
        "locations": ConnectionField(
            make_connection(Location), resolver=locations_resolver
        ),
        "num_locations": Int(required=True, resolver=num_locations_resolver),
    },
    Name: {
        "numeric_year": Int(required=False, resolver=numeric_year_resolver_name),
        # Ideally should be a Name field, but that would create a circular dependency
        "variant_base_id": Int(required=True, resolver=variant_base_id_resolver_name),
        # Classification entries mapped to this Name, ordered by the year of the
        # corresponding Article (ascending; unknown years last)
        "ordered_classification_entries": ConnectionField(
            make_connection(ClassificationEntry),
            resolver=lambda parent, info, first=10, after=None: ordered_classification_entries_resolver(
                parent, info, first, after
            ),
        ),
        # Alias for the count of classification entries (same as num_classification_entries)
        "num_ordered_classification_entries": Int(
            required=True,
            resolver=lambda parent, info: num_ordered_classification_entries_resolver(
                parent, info
            ),
        ),
    },
    Article: {
        "numeric_year": Int(required=False, resolver=numeric_year_resolver_article)
    },
    Person: {
        "aliases": ConnectionField(
            make_connection(Person), resolver=person_aliases_resolver
        ),
        "num_aliases": Int(required=True, resolver=num_aliases_resolver),
    },
    Taxon: {
        "names_missing_field": ConnectionField(
            make_connection(Name),
            resolver=names_missing_field_resolver,
            field=graphene.Argument(String, required=True),
        ),
        "num_names_missing_field": Int(
            required=True,
            resolver=num_names_missing_field_resolver,
            field=graphene.Argument(String, required=True),
        ),
    },
}


def build_derived_field(
    model_cls: type[BaseModel], derived_field: DerivedField[Any]
) -> Field:
    field_name = derived_field.name
    typ = derived_field.get_type()
    if isinstance(typ, type) and issubclass(typ, BaseModel):

        def fk_resolver(parent: ObjectType, info: ResolveInfo) -> ObjectType | None:
            model = get_model(model_cls, parent, info)
            foreign_model_oid = model.get_raw_derived_field(field_name)
            if foreign_model_oid is None:
                return None
            return build_object_type_from_model(typ)(
                id=foreign_model_oid, oid=foreign_model_oid
            )

        return Field(
            lambda: build_object_type_from_model(typ),
            required=False,
            resolver=fk_resolver,
        )
    elif isinstance(typ, type) and issubclass(typ, enum.Enum):
        return Field(
            make_enum(typ),
            required=False,
            resolver=lambda parent, info: get_model(
                model_cls, parent, info
            ).get_derived_field(field_name),
        )
    elif isinstance(typ, type) and typ in TYPE_TO_GRAPHENE:
        return Field(
            TYPE_TO_GRAPHENE[typ],
            required=False,
            resolver=lambda parent, info: get_model(
                model_cls, parent, info
            ).get_derived_field(field_name),
        )
    elif typing_inspect.is_generic_type(typ) and typing_inspect.get_origin(typ) is list:
        (arg_type,) = typing_inspect.get_args(typ)
        if issubclass(arg_type, BaseModel):

            def elt_type() -> type[Connection]:
                return build_connection(build_object_type_from_model(arg_type))

            def list_resolver(
                parent: ObjectType,
                info: ResolveInfo,
                first: int = 10,
                after: str | None = None,
            ) -> Any:
                model = get_model(model_cls, parent, info)
                foreign_model_oids = model.get_raw_derived_field(field_name)
                if foreign_model_oids is None:
                    return []
                object_type = build_object_type_from_model(arg_type)
                return [object_type(id=oid, oid=oid) for oid in foreign_model_oids]

        elif typ in TYPE_TO_GRAPHENE:
            elt_type = build_connection(TYPE_TO_GRAPHENE[arg_type])

            def list_resolver(
                parent: ObjectType,
                info: ResolveInfo,
                first: int = 10,
                after: str | None = None,
            ) -> Any:
                model = get_model(model_cls, parent, info)
                return model.get_derived_field(field_name)

        else:
            assert False, f"unimplemented for {arg_type}"
        return ConnectionField(elt_type, resolver=list_resolver)
    else:
        assert False, f"unimplemented for {typ}"


def build_derived_count_field(
    model_cls: type[BaseModel], derived_field: DerivedField[Any]
) -> Field | None:
    field_name = derived_field.name
    typ = derived_field.get_type()
    if typing_inspect.is_generic_type(typ) and typing_inspect.get_origin(typ) is list:

        def resolver(parent: ObjectType, info: ResolveInfo) -> int:
            model = get_model(model_cls, parent, info)
            value = model.get_raw_derived_field(field_name)
            if value is None:
                return 0
            return len(value)

        return Field(Int, required=True, resolver=resolver)

    return None


@cache
def build_object_type_from_model(model_cls: type[BaseModel]) -> type[ObjectType]:
    namespace = {}
    for name, clirm_field in model_cls.clirm_fields.items():
        if name == "id":
            continue
        namespace[name] = build_graphene_field(model_cls, name, clirm_field)

    for clirm_field in model_cls.clirm_backrefs:
        namespace[clirm_field.related_name] = build_reverse_rel_field(
            model_cls, clirm_field.related_name, clirm_field
        )
        namespace[f"num_{clirm_field.related_name}"] = build_reverse_rel_count_field(
            model_cls, clirm_field.related_name, clirm_field
        )

    for derived_field in model_cls.derived_fields:
        namespace[derived_field.name] = build_derived_field(model_cls, derived_field)
        count_field = build_derived_count_field(model_cls, derived_field)
        if count_field is not None:
            namespace[f"num_{derived_field.name}"] = count_field

    namespace.update(CUSTOM_FIELDS.get(model_cls, {}))

    class Meta:
        interfaces = (Node, Model)

    def get_node(cls: type[ObjectType], info: ResolveInfo, id: int) -> ObjectType:
        return cls(oid=id, id=id)

    namespace["Meta"] = Meta
    namespace["oid"] = Field(Int, required=True)
    namespace["model_cls"] = Field(
        lambda: ModelCls,
        required=True,
        resolver=lambda *args: ModelCls(call_sign=model_cls.call_sign),
    )
    namespace["call_sign"] = Field(
        String, required=True, resolver=lambda *args: model_cls.call_sign
    )
    namespace["get_node"] = classmethod(get_node)

    def page_title_resolver(parent: ObjectType, info: ResolveInfo) -> str:
        model = get_model(model_cls, parent, info)
        return model.get_page_title()

    namespace["page_title"] = Field(String, required=True, resolver=page_title_resolver)

    def redirect_url_resolver(parent: ObjectType, info: ResolveInfo) -> str | None:
        model = get_model(model_cls, parent, info)
        target = model.get_redirect_target()
        if target is None:
            return None
        return target.get_url()

    namespace["redirect_url"] = Field(
        String, required=False, resolver=redirect_url_resolver
    )

    return type(model_cls.__name__, (ObjectType,), namespace)


def build_model_field(model_cls: type[BaseModel]) -> tuple[Field, Field | None]:
    object_type = build_object_type_from_model(model_cls)

    def resolver(parent: ObjectType, info: ResolveInfo, oid: int) -> ObjectType:
        return object_type(oid=oid, id=oid)

    by_label_field: Field | None = None
    if hasattr(model_cls, "label_field"):
        label_field = getattr(model_cls, model_cls.label_field)

        def by_label_resolver(
            parent: ObjectType, info: ResolveInfo, label: str
        ) -> list[ObjectType]:
            objects = model_cls.select_valid().filter(label_field == label)
            return [object_type(id=obj.id, oid=obj.id) for obj in objects]

        by_label_field = List(object_type, label=String(), resolver=by_label_resolver)

    return Field(object_type, oid=Int(), resolver=resolver), by_label_field


def ordered_classification_entries_resolver(
    parent: ObjectType, info: ResolveInfo, first: int = 10, after: str | None = None
) -> list[ObjectType | None]:
    """Classification entries mapped to a Name, ordered by Article year.

    - Orders ascending by Article.valid_numeric_year(); unknown years last.
    - Applies Relay-style pagination similar to other resolvers (uses `after`
      offset convention and returns an extra element for hasNextPage).
    """
    name_model = get_model(Name, parent, info)
    query = name_model.classification_entries
    query = ClassificationEntry.add_validity_check(query)

    entries = list(query)

    def year_key(ce: ClassificationEntry) -> tuple[int, int]:
        art_year = ce.article.valid_numeric_year()
        y = art_year if art_year is not None else 10_000_000
        return (y, ce.article.id)

    entries.sort(key=year_key)

    offset = _decode_after(after)
    limit = first + offset + 1
    sliced = entries[:limit]

    object_type = build_object_type_from_model(ClassificationEntry)
    cache = info.context["request"]
    ret: list[ObjectType] = []
    for ce in sliced:
        ret.append(object_type(id=ce.id, oid=ce.id))
        cache[(ClassificationEntry.call_sign, ce.id)] = ce
    return ret


def num_ordered_classification_entries_resolver(
    parent: ObjectType, info: ResolveInfo
) -> int:
    """Alias for num_classification_entries (count of backrefs)."""
    name_model = get_model(Name, parent, info)
    return name_model.classification_entries.count()


def get_model_resolvers() -> dict[str, Field]:
    resolvers = {}
    for model_cls in BaseModel.__subclasses__():
        field, by_label_field = build_model_field(model_cls)
        snake_name = to_snake_case(model_cls.__name__)
        resolvers[snake_name] = field
        if by_label_field is not None:
            resolvers[f"{snake_name}_by_label"] = by_label_field

    return resolvers


def resolve_by_call_sign(
    parent: ObjectType, info: ResolveInfo, call_sign: str, oid: str
) -> list[ObjectType]:
    try:
        model_cls = get_by_call_sign(call_sign)
    except KeyError:
        return []
    object_type = build_object_type_from_model(model_cls)
    if oid.isdecimal():
        numeric_id = int(oid)
        if not 0 < numeric_id < 2**31:
            return []
        try:
            obj = model_cls.get(id=numeric_id)
        except model_cls.DoesNotExist:
            return []
        if obj.is_invalid() and not obj.get_redirect_target():
            return []
        info.context["request"][(model_cls.call_sign, numeric_id)] = obj
        return [object_type(oid=numeric_id, id=numeric_id)]
    else:
        if not model_cls.label_field_has_underscores:
            oid = oid.replace("_", " ")
        objs = model_cls.select_valid().filter(
            getattr(model_cls, model_cls.label_field) == oid
        )
        return [object_type(id=obj.id, oid=obj.id) for obj in objs]


def resolve_documentation(
    parent: ObjectType, info: ResolveInfo, path: str
) -> str | None:
    if not re.match(r"^[a-zA-Z\-\d]+(/[a-zA-Z\-\d]+)?$", path):
        return None
    full_path = DOCS_ROOT / (path + ".md")
    if full_path.exists():
        return render_markdown(full_path.read_text())
    return None


def resolve_autocompletions(
    parent: ModelCls, info: ResolveInfo, field: str | None = None
) -> list[str]:
    model_cls = get_by_call_sign(parent.call_sign)
    if field is None:
        field = model_cls.label_field
    return model_cls.getter(field).get_all()


def resolve_autocomplete(
    parent: ModelCls,
    info: ResolveInfo,
    query: str,
    field: str | None = None,
    limit: int = 20,
) -> list[str]:
    normalized_query = query.casefold()
    if not normalized_query:
        return []
    return [
        value
        for value in resolve_autocompletions(parent, info, field)
        if normalized_query in value.casefold()
    ][: min(limit, 50)]


def get_by_call_sign(call_sign: str) -> type[BaseModel]:
    return CALL_SIGN_TO_MODEL[call_sign.upper()]


class ModelConnection(Connection):
    class Meta:
        node = Model


def resolve_newest(
    parent: ModelCls, info: ResolveInfo, first: int = 10, after: str | None = None
) -> list[Model]:
    model_cls = get_by_call_sign(parent.call_sign)
    object_type = build_object_type_from_model(model_cls)
    query = model_cls.select_valid().order_by(model_cls.id.desc())
    query = query.limit(first + _decode_after(after) + 1)
    ret = []
    cache = info.context["request"]
    for obj in query:
        ret.append(object_type(id=obj.id, oid=obj.id))
        cache[(model_cls.call_sign, obj.id)] = obj
    return ret


class ModelCls(ObjectType):
    call_sign = String(required=True)
    name = String(
        required=True,
        resolver=lambda self, *args: get_by_call_sign(self.call_sign).__name__,
    )
    autocompletions = Field(
        NonNull(List(NonNull(String))),
        field=String(required=False),
        resolver=resolve_autocompletions,
    )
    autocomplete = Field(
        NonNull(List(NonNull(String))),
        query=String(required=True),
        field=String(required=False),
        limit=Int(required=False),
        resolver=resolve_autocomplete,
    )
    newest = ConnectionField(
        NonNull(ModelConnection),
        first=Int(required=False),
        after=String(required=False),
        resolver=resolve_newest,
    )


class SearchResult(ObjectType):
    model = Field(Model)
    context = String(required=False)
    highlight = String(required=False)
    source_token = String(required=False)

    @classmethod
    def from_hit(cls, hit: dict[str, Any]) -> SearchResult:
        document_id = hit["id"]
        pieces = document_id.split("/")
        if len(pieces) == 3:
            call_sign, oid, page = pieces
            context = (
                Article(int(oid)).get_pdf_page_label(int(page))
                if call_sign == "a"
                else f"Page {page}"
            )
        else:
            call_sign, oid = pieces
            context = None
        model_cls = get_by_call_sign(call_sign)
        object_type = build_object_type_from_model(model_cls)
        model = object_type(oid=int(oid), id=int(oid))
        highlights = [value for value in hit["highlights"].values() if "**" in value]
        return SearchResult(
            model=model,
            context=context,
            highlight=" .. ".join(highlights) if highlights else None,
        )

    @classmethod
    def from_page_hit(
        cls, article_id: int, page_num: int, snippet: str, source: Any = None
    ) -> SearchResult:
        object_type = build_object_type_from_model(Article)
        model = object_type(oid=article_id, id=article_id)
        return SearchResult(
            model=model,
            context=Article(article_id).get_indexed_page_label(
                page_num, reference=source
            ),
            source_token=source.cache_key() if source else None,
            highlight=_snippet_to_highlight(snippet) if snippet else None,
        )


def _snippet_to_highlight(snippet: str) -> str:
    # Convert FTS snippet markup <b>...</b> to the frontend's expected **...** style
    return snippet.replace("<b>", "**").replace("</b>", "**")


class SearchResultConnection(Connection):
    class Meta:
        node = SearchResult


def resolve_search(
    parent: ObjectType,
    info: ResolveInfo,
    query: str,
    first: int = 10,
    after: str | None = None,
) -> list[SearchResult | None]:
    # Use the local FTS search database (articles-only full text)
    from taxonomy import search as fts

    offset = _decode_after(after)
    limit = first + offset + 1  # +1 so Relay can know if more results exist
    hits = fts.search(query, limit=limit, offset=offset)
    results = [
        SearchResult.from_page_hit(h.article_id, h.page_num, h.snippet, h.source)
        for h in hits
    ]
    return [None] * offset + results


class PossibleHomonym(ObjectType):
    name = Field(build_object_type_from_model(Name), required=True)
    exact_name_match = Boolean(required=True)
    fuzzy_name_match = Boolean(required=True)
    same_original_genus = Boolean(required=True)
    same_current_genus = Boolean(required=True)
    edit_distance = Int(required=False)
    related_genus = Boolean(required=True)
    is_current_homonym = Boolean(required=True)


class HomonymData(ObjectType):
    genera = List(NonNull(build_object_type_from_model(Name)), required=True)
    homonyms = List(NonNull(PossibleHomonym), required=True)


def resolve_possible_homonyms(
    parent: ObjectType, info: ResolveInfo, genus_name: str, root_name: str
) -> HomonymData:
    genera, names = models.name.lint.homonymy.get_possible_homonyms(
        genus_name, root_name
    )
    name_cls = build_object_type_from_model(Name)
    homonyms = [
        PossibleHomonym(
            name=name_cls(oid=nam.id, id=nam.id),
            exact_name_match=ph.exact_name_match,
            fuzzy_name_match=ph.fuzzy_name_match,
            same_original_genus=ph.same_original_genus,
            same_current_genus=ph.same_current_genus,
            edit_distance=ph.edit_distance,
            related_genus=ph.related_genus,
            is_current_homonym=ph.is_current_homonym(),
        )
        for (nam, ph) in sorted(
            names,
            key=lambda pair: (
                not pair[1].is_current_homonym(),
                pair[0].get_date_object(),
            ),
        )
    ]
    return HomonymData(
        genera=[
            name_cls(oid=nam.id, id=nam.id)
            for nam in sorted(genera, key=lambda nam: nam.get_date_object())
        ],
        homonyms=homonyms,
    )


class QueryRoot(ObjectType):
    node = Node.Field()
    by_call_sign = List(
        Model,
        call_sign=String(required=True),
        oid=String(required=True),
        resolver=resolve_by_call_sign,
    )
    documentation = String(
        required=False, path=String(required=True), resolver=resolve_documentation
    )
    model_cls = Field(
        ModelCls,
        call_sign=String(required=True),
        required=True,
        resolver=lambda self, info, call_sign: ModelCls(call_sign=call_sign),
    )
    search = ConnectionField(
        SearchResultConnection, query=String(required=True), resolver=resolve_search
    )
    species_homonyms = Field(
        HomonymData,
        genus_name=String(required=True),
        root_name=String(required=True),
        resolver=resolve_possible_homonyms,
    )
    locals().update(get_model_resolvers())


@cache
def has_library() -> bool:
    options = get_options()
    return options.library_mode != "legacy" or options.library_path.exists()


class OpenArticle(Mutation):
    class Arguments:
        article_id = Int(required=True)
        indexed_source = Boolean(required=False, default_value=False)
        source_token = String(required=False)

    ok = Boolean()

    def mutate(
        self,
        info: ResolveInfo,
        article_id: int,
        *,
        indexed_source: bool = False,
        source_token: str | None = None,
    ) -> OpenArticle:
        if not has_library():
            return OpenArticle(ok=False)
        try:
            art = Article.get(id=article_id)
        except Article.DoesNotExist:
            return OpenArticle(ok=False)
        if indexed_source or source_token is not None:
            if source_token is None:
                raise ValueError("Opening a search result requires its sourceToken")
            art.open_indexed_source(expected_source=source_token)
        else:
            art.openf()
        return OpenArticle(ok=True)


class MutationRoot(ObjectType):
    open_article = OpenArticle.Field()


schema = Schema(query=QueryRoot, mutation=MutationRoot, types=TYPES)


def get_schema_string(schema: Schema) -> str:
    # Graphene has a bug in the str() of its schema, where it puts multiple interfaces
    # as "A, B" instead of "A & B". Hacky workaround (that will work only as long as
    # we have at most two interfaces).
    return re.sub(r" implements ([A-Z][a-z]+), ", r" implements \1 & ", str(schema))


def validate_no_conflicting_model_fields(schema: Schema) -> None:
    """Validate that fields with the same name on types implementing Model have
    identical GraphQL types (including nullability).

    Uses the SDL string of the schema for portability across Graphene versions.
    """
    sdl = get_schema_string(schema)

    # Regex to capture: type <Name> implements <Interfaces> { <body> }
    type_re = re.compile(
        r"type\s+([A-Za-z_][A-Za-z0-9_]*)\s+implements\s+([^\{]+)\{(.*?)\}", re.DOTALL
    )

    def parse_field_line(line: str) -> tuple[str, str] | None:
        if ":" not in line:
            return None
        # Remove directives after type
        line_no_dir = line.split("@", 1)[0]
        name_part, type_part = line_no_dir.split(":", 1)
        name_token = name_part.strip()
        if "(" in name_token:
            name_token = name_token.split("(", 1)[0].strip()
        type_token = type_part.strip()
        type_token = type_token.split("#", 1)[0].strip()
        if not name_token or not type_token:
            return None
        return name_token, type_token

    # field_name -> { type_name -> type_str }
    field_matrix: dict[str, dict[str, str]] = {}
    for m in type_re.finditer(sdl):
        type_name = m.group(1)
        interfaces = m.group(2)
        if "Model" not in interfaces:
            continue
        body = m.group(3)
        for raw_line in body.splitlines():
            line = raw_line.strip()
            if not line or line.startswith(("#", "}")):
                continue
            parsed = parse_field_line(line)
            if not parsed:
                continue
            fname, ftype = parsed
            if fname in {
                "id",
                "oid",
                "call_sign",
                "page_title",
                "redirect_url",
                "model_cls",
            }:
                continue
            field_matrix.setdefault(fname, {})[type_name] = ftype

    problems: list[tuple[str, dict[str, str]]] = []
    for fname, per_type in field_matrix.items():
        if len(per_type) <= 1:
            continue
        if len(set(per_type.values())) > 1:
            problems.append((fname, per_type))

    if problems:
        msgs = ["GraphQL schema field type conflicts detected on Model implementers:"]
        for fname, by_type in sorted(problems, key=lambda p: p[0]):
            details = ", ".join(
                f"{t}:{ty}" for t, ty in sorted(by_type.items(), key=lambda p: p[0])
            )
            msgs.append(f" - {fname}: {details}")
        print("WARNING:", "\n".join(msgs))
