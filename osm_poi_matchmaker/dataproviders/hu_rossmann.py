# -*- coding: utf-8 -*-

try:
    import logging
    import sys
    import os
    import re
    import traceback
    import requests
    from osm_poi_matchmaker.utils import config
    from osm_poi_matchmaker.libs.address import extract_street_housenumber_better_2, clean_city, \
        clean_opening_hours, clean_string
    from osm_poi_matchmaker.libs.geo import check_hu_boundary
    from osm_poi_matchmaker.libs.json_cache import load_or_fetch_json
    from osm_poi_matchmaker.libs.osm_tag_sets import POS_HU_GEN, PAY_CASH
    from osm_poi_matchmaker.utils.enums import WeekDaysLong
    from osm_poi_matchmaker.utils.data_provider import DataProvider
    from osm_poi_matchmaker.utils.enums import FileType
except ImportError as err:
    logging.error('Error %s import module: %s', __name__, err)
    logging.exception('Exception occurred')

    sys.exit(128)

# The uzletkereso page used to embed the store list as Next.js page props, but the site (now on
# shop.rossmann.hu) fetches it client-side from the storefront's own GraphQL API instead.
GRAPHQL_URL = 'https://api.rossmann.hu/graphql'
STORES_QUERY = '''
query stores {
    stores {
        id
        name
        zip_code
        city
        lat
        lng
        street
        address
        openings
        services
        is_open
    }
}
'''

AVOID_NAME = '(dm|müller|muller)'


class hu_rossmann(DataProvider):
    """Imports Rossmann drugstore locations in Hungary from Rossmann's GraphQL API."""

    def contains(self):
        self.link = GRAPHQL_URL
        self.tags = {'shop': 'chemist', 'operator': 'Rossmann Magyarország Kft.',
                     'operator:addr': '2225 Üllő, Sóderes köz 6.', 'ref:HU:vatin': '11149769-2-44',
                     'ref:HU:company': '13-09-088090', 'operator:wikidata': 'Q142837302',
                     'ref:vatin': 'HU11149769', 'brand': 'Rossmann', 'brand:wikidata': 'Q316004',
                     'brand:wikipedia': 'de:Dirk Rossmann GmbH', 'contact:email': 'ugyfelszolgalat@rossmann.hu',
                     'contact:phone': '+36 29 889 800', 'contact:mobile': '+36 70 469 2800',
                     'contact:facebook': 'Rossmann.hu',
                     'contact:youtube': 'https://www.youtube.com/channel/UCmUCPmvMLL3IaXRBtx7-J7Q',
                     'contact:instagram': 'rossmannhungary', 'air_conditioning': 'yes'}
        self.filetype = FileType.json
        self.filename = '{}.{}'.format(self.__class__.__name__, self.filetype.name)

    def types(self):
        hurossmche = self.tags.copy()
        hurossmche.update(POS_HU_GEN)
        hurossmche.update(PAY_CASH)
        self.__types = [
            {'poi_code': 'hurossmche', 'poi_common_name': 'Rossmann', 'poi_type': 'chemist',
             'poi_tags': hurossmche, 'poi_url_base': 'https://www.rossmann.hu', 'poi_search_name': 'rossmann',
             'poi_search_avoid_name': AVOID_NAME, 'additional_ref_name': 'ref',
             'osm_search_distance_perfect': 2000, 'osm_search_distance_safe': 200,
             'osm_search_distance_unsafe': 3},
        ]
        return self.__types

    def __fetch_stores(self):
        response = requests.post(GRAPHQL_URL, json={'query': STORES_QUERY}, timeout=60)
        response.raise_for_status()
        return response.json().get('data', {}).get('stores')

    def process(self):
        try:
            cache_file = os.path.join(self.download_cache, self.filename)
            pois = load_or_fetch_json(cache_file, self.download_cache, self.__fetch_stores,
                                      config.get_download_use_cached_data())
            if pois is not None:
                for poi_data in pois:
                    try:
                        # Assign: code, postcode, city, name, branch, website, original, street, housenumber, conscriptionnumber, ref, geom
                        self.data.code = 'hurossmche'
                        self.data.lat, self.data.lon = check_hu_boundary(poi_data.get('lat'), poi_data.get('lng'))
                        self.data.postcode = clean_string(poi_data.get('zip_code'))
                        self.data.city = clean_city(poi_data.get('city'))
                        self.data.street, self.data.housenumber, self.data.conscriptionnumber = extract_street_housenumber_better_2(
                                poi_data.get(('street')))
                        opening_hours_raw = poi_data.get('openings')
                        if opening_hours_raw is not None:
                            opening_hours_dict = opening_hours_raw.split("\n")
                            for i in range(0, 7):
                                opening, closing = clean_opening_hours(opening_hours_dict[i])
                                if opening is not None and closing is not None:
                                    self.data.day_open_close(i, opening, closing)
                                else:
                                    self.data.day_open_close(i, None, None)
                        # The API's store id is the same number printed on Rossmann receipts
                        self.data.ref = clean_string(poi_data.get('id'))
                        self.data.original = clean_string(poi_data.get(('address')))
                        self.data.public_holiday_open = False
                        self.data.add()
                    except Exception as e:
                        logging.exception('Exception occurred: {}'.format(e))
                        logging.exception(traceback.format_exc())
                        logging.exception(poi_data)
        except Exception as e:
            logging.exception('Exception occurred: {}'.format(e))
            logging.exception(traceback.format_exc())
