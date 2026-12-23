from rdflib import Literal, BNode, URIRef

from ckanext.dcat.profiles import (
    DCT,
    DCAT,
    DCT,
    XSD,
    SKOS,
    ADMS,
    RDFS,
    RDF,
    OWL,
)

from .base import URIRefOrLiteral, CleanedURIRef

from ckanext.dcat import vocabularies
from ckanext.dcat.utils import dataset_uri, resource_uri

from .euro_dcat_ap_2 import EuropeanDCATAP2Profile
from .euro_dcat_ap_scheming import EuropeanDCATAPSchemingProfile


class EuropeanDCATAP3Profile(EuropeanDCATAP2Profile, EuropeanDCATAPSchemingProfile):
    """
    An RDF profile based on the DCAT-AP 3 for data portals in Europe
    """

    def parse_dataset(self, dataset_dict, dataset_ref):

        # Call base method for common properties
        dataset_dict = self._parse_dataset_base(dataset_dict, dataset_ref)

        # DCAT AP v2 properties also applied to higher versions
        dataset_dict = self._parse_dataset_v2(dataset_dict, dataset_ref)

        # DCAT AP v2 scheming fields
        dataset_dict = self._parse_dataset_v2_scheming(dataset_dict, dataset_ref)

        # DCAT AP v3: hasVersion
        dataset_dict = self._parse_dataset_v3(dataset_dict, dataset_ref)

        return dataset_dict

    def _parse_dataset_v3(self, dataset_dict, dataset_ref):

        # version
        value = self._object_value(dataset_ref, DCAT.version)
        if value:
            dataset_dict["version"] = value

        # hasVersion
        values = self._object_value_list(dataset_ref, DCAT.hasVersion)
        if values:
            dataset_dict["has_version"] = values

        return dataset_dict

    def graph_from_dataset(self, dataset_dict, dataset_ref):

        # Call base method for common properties
        self._graph_from_dataset_base(dataset_dict, dataset_ref)

        # DCAT AP v2 properties also applied to higher versions
        self._graph_from_dataset_v2(dataset_dict, dataset_ref)

        # DCAT AP v2 scheming fields
        self._graph_from_dataset_v2_scheming(dataset_dict, dataset_ref)

        # DCAT AP v3 properties also applied to higher versions
        self._graph_from_dataset_v3(dataset_dict, dataset_ref)

    def graph_from_resource(
        self,
        dataset_dict,
        dataset_ref,
        resource_dict,
        distribution_ref=None,
        resource_license_fallback=None,
    ):

        # Call base method for common properties
        self._graph_from_resource_base(
            dataset_dict, dataset_ref, resource_dict, distribution_ref, resource_license_fallback
        )

        # DCAT AP v2 properties also applied to higher versions
        self._graph_from_resource_v2(
            dataset_dict, dataset_ref, resource_dict, distribution_ref, resource_license_fallback
        )

        # DCAT AP v2 resource scheming fields
        self._graph_from_resource_v2_scheming(
            dataset_dict, dataset_ref, resource_dict, distribution_ref, resource_license_fallback
        )

        # DCAT AP v3 properties also applied to higher versions
        self._graph_from_resource_v3(
            dataset_dict, dataset_ref, resource_dict, distribution_ref, resource_license_fallback
        )

    def graph_from_catalog(self, catalog_dict, catalog_ref):

        self._graph_from_catalog_base(catalog_dict, catalog_ref)

    def _graph_from_dataset_v3(self, dataset_dict, dataset_ref):

        dataset_series = False
        data_service = False

        # TODO: support custom type names (ckan/ckanext-dataset-series#6)
        if dataset_dict.get("type") == "dataset_series":
            dataset_series = True
            self.g.remove((dataset_ref, RDF.type, None))
            self.g.add((dataset_ref, RDF.type, DCAT.DatasetSeries))

        elif dataset_dict.get("type") == "data_service":
            data_service = True
            self.g.remove((dataset_ref, RDF.type, None))
            self.g.add((dataset_ref, RDF.type, DCAT.DataService))

        # version own:versionInfo -> dcat:version
        self.g.remove((dataset_ref, OWL.versionInfo, None))
        self._add_triple_from_dict(
            dataset_dict,
            dataset_ref,
            DCAT.version,
            "version",
            _type=Literal,
        )

        # hasVersion
        items = [
            ("has_version", DCAT.hasVersion, None, URIRefOrLiteral),
        ]
        self._add_list_triples_from_dict(dataset_dict, dataset_ref, items)

        # Remove dct.type from License
        for subject, predicate, object in self.g.triples((None, DCT.license, None)):
            self.g.remove((object, DCT.type, None))

        # byteSize decimal -> nonNegativeInteger
        for subject, predicate, object in self.g.triples((None, DCAT.byteSize, None)):
            if object and object.datatype == XSD.decimal:
                self.g.remove((subject, predicate, object))

                self.g.add(
                    (
                        subject,
                        predicate,
                        Literal(int(object), datatype=XSD.nonNegativeInteger),
                    )
                )

        # Other identifiers
        value = self._get_dict_value(dataset_dict, "alternate_identifier")
        if value:
            items = self._read_list_value(value)
            for item in items:
                identifier = BNode()
                self.g.add((dataset_ref, ADMS.identifier, identifier))
                self.g.add((identifier, RDF.type, ADMS.Identifier))
                self.g.add((identifier, SKOS.notation, Literal(item)))

        # Dataset Series
        if dataset_series and dataset_dict.get("series_navigation"):

            if dataset_dict["series_navigation"].get("first"):
                self.g.add(
                    (
                        dataset_ref,
                        DCAT.first,
                        URIRef(dataset_uri(dataset_dict["series_navigation"]["first"])),
                    )
                )
            if dataset_dict["series_navigation"].get("last"):
                self.g.add(
                    (
                        dataset_ref,
                        DCAT.last,
                        URIRef(dataset_uri(dataset_dict["series_navigation"]["last"])),
                    )
                )
        elif dataset_dict.get("in_series"):
            for series_id in dataset_dict["in_series"]:
                # TODO: dataset type?
                self.g.add(
                    (dataset_ref, DCAT.inSeries, URIRef(dataset_uri({"id": series_id})))
                )
                for series_nav in dataset_dict.get("series_navigation", []):
                    if series_nav["id"] == series_id:
                        if series_nav.get("previous"):
                            self.g.add(
                                (
                                    dataset_ref,
                                    DCAT.prev,
                                    URIRef(dataset_uri(series_nav["previous"])),
                                )
                            )
                        if series_nav.get("next"):
                            self.g.add(
                                (
                                    dataset_ref,
                                    DCAT.next,
                                    URIRef(dataset_uri(series_nav["next"])),
                                )
                            )

        # Data Service
        if data_service:

            # License
            if license := dataset_dict.get("license_url", dataset_dict.get("license_id")):
                license_ref = URIRefOrLiteral(license)
                self.g.add((license_ref, RDF.type, DCT.LicenseDocument))
                self.g.add((dataset_ref, DCT.license, license_ref))


            for dataset_id in dataset_dict.get("serves_dataset", []):
                self.g.add(
                    (
                        dataset_ref,
                        DCAT.servesDataset,
                        URIRef(dataset_uri({"id": dataset_id})),
                    )
                )

            # Endpoint URL, Description and Format are seriliazed from resources
            # in _graph_from_resource_v3()

    def _graph_from_resource_v3(
        self, dataset_dict, dataset_ref, resource_dict, distribution_ref, resource_license_fallback
    ):

        if distribution_ref is None:
            distribution_ref = CleanedURIRef(resource_uri(resource_dict))

        data_service = dataset_dict.get("type") == "data_service"

        # byteSize decimal -> nonNegativeInteger
        for subject, predicate, object in self.g.triples((None, DCAT.byteSize, None)):
            if object and object.datatype == XSD.decimal:
                self.g.remove((subject, predicate, object))

                self.g.add(
                    (
                        subject,
                        predicate,
                        Literal(int(object), datatype=XSD.nonNegativeInteger),
                    )
                )

        # Data Services: add endpoint info to the dataset (dcat:DataService),
        # not the distribution
        if data_service:

            # Remove distribution
            self._remove_property_and_children(
                dataset_ref, DCAT.distribution, distribution_ref
            )

            for key, predicate, fallbacks, _type, datatype, _class in (
                ("url", DCAT.endpointURL, None, URIRef, None, RDFS.Resource),
                (
                    "endpoint_description",
                    DCAT.endpointDescription,
                    None,
                    URIRefOrLiteral,
                    None,
                    RDFS.Resource,
                ),
            ):
                self._add_triple_from_dict(
                    resource_dict,
                    dataset_ref,
                    predicate,
                    key,
                    fallbacks=fallbacks,
                    _type=_type,
                    _datatype=datatype,
                    _class=_class,
                )

        if resource_dict.get("format"):
            self.g.add(
                (
                    dataset_ref,
                    DCT["format"],
                    URIRefOrLiteral(
                        vocabularies.file_types.lookup(ckan=resource_dict["format"])
                    ),
                )
            )
