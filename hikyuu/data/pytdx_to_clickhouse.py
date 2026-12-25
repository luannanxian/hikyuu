# coding:utf-8
#
# The MIT License (MIT)
#
# Copyright (c) 2010-2019 fasiondog/hikyuu
#
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in all
# copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
# SOFTWARE.

import sys
import os
import math
import datetime
from hikyuu.data import _pytdx_stream as stream
from configparser import ConfigParser

from hikyuu.util import hku_error, hku_debug

from hikyuu import Datetime, is_valid_license, KDataToClickHouseImporter
from hikyuu.data._pytdx_listings import (
    import_index_name, import_stock_name, update_stock_info,
)
from hikyuu.data._pytdx_duplicates import warn_duplicate_dates
from hikyuu.data.common import STOCKTYPE, get_a_stktype_list
from hikyuu.util import hku_catch, hku_info, hku_warn
from hikyuu.data.common_pytdx import to_pytdx_market, pytdx_get_day_trans
from hikyuu.data.common_clickhouse import (
    get_stock_list,
    get_table,
    _update_extern_data,
    from_ch_timestamp,
)


__all__ = [
    'import_index_name', 'import_stock_name', 'update_stock_info', 'ProgressBar', 'guess_day_n_step',
    'guess_1min_n_step', 'guess_5min_n_step', 'import_one_stock_data', 'get_clickhouse_importer',
    'import_data', 'get_trans_table', 'import_on_stock_trans', 'import_trans', 'get_time_table',
    'import_on_stock_time', 'import_time', 'clear_extern_data',
]


def ProgressBar(cur, total):
    percent = "{:.0%}".format(cur / total)
    sys.stdout.write("\r")
    sys.stdout.write("[%-50s] %s" % ("=" * int(math.floor(cur * 50 / total)), percent))
    sys.stdout.flush()


def guess_day_n_step(last_datetime):
    last_date = int(last_datetime // 10000)
    today = datetime.date.today()

    last_y = last_date // 10000
    n = int((today.year - last_y + 1) * 250 // 800)

    step = 800
    if n < 1:
        last_m = last_date // 100 - last_y * 100
        last_d = last_date - (last_y * 10000 + last_m * 100)
        step = (today - datetime.date(last_y, last_m, last_d)).days + 1
        if step > 800:
            n = 1
            step = 800
    return (n, step)


def guess_1min_n_step(last_datetime):
    last_date = int(last_datetime // 10000)
    today = datetime.date.today()

    last_y = last_date // 10000
    last_m = last_date // 100 - last_y * 100
    last_d = last_date - (last_y * 10000 + last_m * 100)

    n = int(((today - datetime.date(last_y, last_m, last_d)).days * 240 + 1) // 800)
    step = 800
    if n < 1:
        step = (today - datetime.date(last_y, last_m, last_d)).days * 240 + 1
    elif n > 99:
        n = 99

    return (n, step)


def guess_5min_n_step(last_datetime):
    last_date = int(last_datetime // 10000)
    today = datetime.date.today()

    last_y = last_date // 10000
    last_m = last_date // 100 - last_y * 100
    last_d = last_date - (last_y * 10000 + last_m * 100)

    n = int(((today - datetime.date(last_y, last_m, last_d)).days * 48 + 1) // 800)
    step = 800
    if n < 1:
        step = (today - datetime.date(last_y, last_m, last_d)).days * 48 + 1
    elif n > 99:
        n = 99

    return (n, step)


def import_one_stock_data(
    connect, api, market, ktype, stock_record, startDate=199012191500
):
    return stream.bars(connect, api, market.upper(), ktype, stock_record, startDate)


def clear_extern_data(connect, market, data_type):
    """Kept for callers using the old API. The importer now refreshes only affected tails."""
    hku_warn("保留 {} {} 原扩展数据，由导入任务逐只更新", market, data_type)


@hku_catch(ret=None)
def get_clickhouse_importer():
    filename = os.path.expanduser('~') + '/.hikyuu/hikyuu.ini'
    config = ConfigParser()
    config.read(filename, encoding='utf-8')
    importer = KDataToClickHouseImporter()
    return importer if importer.set_config(config.get("kdata", "host"), config.getint("kdata", "port", fallback=9000),
                                           config.get("kdata", "usr"), config.get("kdata", "pwd")) else None


def import_data(
    connect,
    market,
    ktype,
    quotations,
    api,
    dest_dir,
    startDate=199012190000,
    progress=ProgressBar,
):
    """Append verified pages without deleting the previous record on failure."""
    market = market.upper()
    stocks = get_stock_list(connect, market, quotations)
    duplicates = stream.check_list(market, stocks)
    issues = sorted(duplicates)
    add_record_count = 0
    for i, stock in enumerate(stocks):
        if stock[2] and stock[1] not in duplicates:
            count, success, last = import_one_stock_data(connect, api, market, ktype, stock, startDate)
            add_record_count += count
            if not success:
                issues.append(f'{market}{stock[1]} {ktype} {last}')
            elif ktype in ('DAY', '5MIN'):
                updates = _update_extern_data(connect, market, stock[1], ktype, stream.refresh_tail)
                for period, rows in updates.items():
                    if rows:
                        connect.insert(get_table(connect, market, stock[1], period)[0], rows)
        if progress:
            progress(i, len(stocks))

    stream.finish(issues, add_record_count)

    warn_duplicate_dates(connect, market, ktype)

    if ktype == "DAY":
        update_stock_info(connect, market)

    return add_record_count


@hku_catch(trace=True, re_raise=True)
def get_trans_table(connect, market, code):
    return get_table(connect, market, code, 'transdata')


def import_on_stock_trans(connect, api, market, stock_record, max_days):
    return [r for page in stream.days(connect, api, market.upper(), stock_record, 'transdata', max_days) for r in page]


def import_trans(
    connect, market, quotations, api, dest_dir, max_days=30, progress=ProgressBar
):
    market = market.upper()
    add_record_count = stream.details(connect, api, market, get_stock_list(connect, market, quotations),
                                      'transdata', max_days, progress)

    warn_duplicate_dates(connect, market, 'transdata')

    return add_record_count


def get_time_table(connect, market, code):
    return get_table(connect, market, code, 'timeline')


def import_on_stock_time(connect, api, market, stock_record, max_days):
    return [r for page in stream.days(connect, api, market.upper(), stock_record, 'timeline', max_days) for r in page]


def import_time(connect, market, quotations, api, dest_dir, max_days=9000, progress=ProgressBar):
    market = market.upper()
    add_record_count = stream.details(connect, api, market, get_stock_list(connect, market, quotations),
                                      'timeline', max_days, progress)

    warn_duplicate_dates(connect, market, 'timeline')

    return add_record_count
