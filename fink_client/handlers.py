#!/usr/bin/env python
# Copyright 2019-2026 AstroLab Software
# Author: Julien Peloton and Emille Ishida
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
import time
import logging
import numpy as np

from astropy.time import Time
from tabulate import tabulate

import json
import math
from pathlib import Path

from fink_client.consumer import extract_id_from_lsst
from fink_client.avro_utils import write_alert

from fink_client.botlib import (
    get_curve_ztf,
    get_curve_lsst,
    get_cutout,
    msg_handler_tg,
    msg_handler_slack,
)

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)
_LOG = logging.getLogger(__name__)

# keep record to show objects once per night
SENT_TNS_FILE = Path("/media3/forbots/logs/telegram_sent_tns_snia.json")
SENT_EARLY_FILE = Path("/media3/forbots/logs/telegram_sent_early_snia.json")
SENT_HOSTLESS_FILE = Path("/media3/forbots/logs/telegram_sent_hostless.json")


SENT_EARLY_SLACK_FILE = Path("/media3/forbots/logs/slack_sent_early_snia.json")

KEEP_NIGHTS = 3  # nights to remember

def already_sent(obj_id, mjd, topic, app='telegram'):
    """Check rather the object was sent tonight. Record if not.

    Parameters
    ----------
    obj_id: str
        diaSource.objectId
    mjd: float
        time of observation
    topic: str
        fink topic alert source
    app: str (optional)
        options are telegram or slack. Default is telegram.

    Returns
    -------
    bool
        True if the object was already sent.
    """
    # Night label changes at 12:00 UTC (daytime in Chile)
    night = math.floor(mjd - 0.5)
    key = f"{obj_id}_{night}"

    if topic == 'fink_early_snia_candidate_lsst' and app == 'telegram':
        SENT_FILE = SENT_EARLY_FILE
    elif topic == 'fink_early_snia_candidate_lsst' and app == 'slack':
        SENT_FILE = SENT_EARLY_SLACK_FILE
    elif topic == 'fink_snia_in_tns_lsst':
        SENT_FILE = SENT_TNS_FILE
    elif topic == 'fink_hostless_candidate_lsst':
        SENT_FILE = SENT_HOSTLESS_FILE
        
    try:
        sent = set(json.loads(SENT_FILE.read_text())) if SENT_FILE.exists() else set()
    except Exception:
        sent = set()

    if key in sent:
        return True

    # Drop keys older than KEEP_NIGHTS, then add the new one
    sent = {k for k in sent if int(k.rsplit("_", 1)[1]) >= night - KEEP_NIGHTS}
    sent.add(key)
    SENT_FILE.write_text(json.dumps(sorted(sent)))
    
    return False


def display_alerts_as_table(survey, topic, alert) -> None:
    """Display table based on input survey

    Parameters
    ----------
    survey: str
        lsst or ztf
    topic: str
        Topic name
    alert: dict
        Dictionary containing alert data

    """
    utc = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime())
    if survey == "ztf":
        table = [
            [
                Time(alert["candidate"]["jd"], format="jd").iso,
                utc,
                topic,
                alert["objectId"],
                alert["cdsxmatch"],
                alert["candidate"]["magpsf"],
            ],
        ]
        header = [
            "Emitted at (UTC)",
            "Received at (UTC)",
            "Topic",
            "objectId",
            "Simbad",
            "Magnitude",
        ]
    elif survey == "lsst":
        id_value, id_name = extract_id_from_lsst(alert)
        table = [
            [
                Time(
                    alert["diaSource"]["midpointMjdTai"], format="mjd", scale="tai"
                ).utc.iso,
                utc,
                topic,
                id_value,
            ]
        ]
        header = ["Emitted at (UTC)", "Received at (UTC)", "Topic", id_name]

    print(tabulate(table, header, tablefmt="pretty"))


def store_alert(
    alert: dict, schema: str, outdir: str, survey: str, overwrite: bool = True
) -> None:
    """Store alerts on disk

    Parameters
    ----------
    alerts: dict
        Dictionary with alert data
    schema: str or dict
        Path to Avro schema of the alert, or parsed schema.
    outdir: str
        Directory where to store alerts
    survey: str
        Survey name, among ztf or lsst
    overwrite: bool, optional
        If True, overwrite files with the same name.
        Default is True.
    """
    if survey == "ztf":
        id1 = "objectId"
        id2 = "candid"
    elif survey == "lsst":
        id1 = "diaSourceId"
        id2 = None

    write_alert(
        alert,
        schema,
        outdir,
        overwrite=overwrite,
        id1=id1,
        id2=id2,
    )


def send_to_telegram(
    alert: dict, survey: str, topic: str, token: str, channel: str
) -> None:
    """Send alerts to a Telegram channel

    Parameters
    ----------
    alerts: dict
        Dictionary with alert data
    survey: str
        Survey name, among ztf or lsst
    topic: str
        Topic name
    token: str
        Telegram bot token
    channel: str
        Name of the Telegram channel. Must start with @.

    """
    print(f"send_to_telegram called: survey={survey}, topic={topic}")
    if survey == "ztf":
        oid = alert["objectId"]
        curve_png, status_code_curve = get_curve_ztf(alert, origin="alert")
        cutout, status_code_cutout = get_cutout(
            cutout=alert["cutoutScience"]["stampData"], gzipped=True
        )

    elif survey == "lsst":
        src = alert["diaSource"]
        if already_sent(src["diaObjectId"], src["midpointMjdTai"], topic):
            return
        
        # get info in the alert package
        oid = alert["diaSource"]["diaObjectId"]
        ra = np.round(alert['diaSource']['ra'],2)
        dec = np.round(alert['diaSource']['dec'],2)
        band = alert['diaSource']['band']
        tns_type = alert['xm']['tns_type']
        tns_name = alert['xm']['tns_fullname']

        if isinstance(alert['clf']['earlySNIa_score'], float):
            prob_earlysnia = np.round(alert['clf']['earlySNIa_score'],2)
        else:
            prob_earlysnia = None

        if isinstance(alert['clf']['elephant_kstest_template'], float):
            score_hostless = np.round(alert['clf']['elephant_kstest_template'], 2)
        else:
            score_hostless = None

        if isinstance(alert['xm']['tns_redshift'], float):
            redshift = np.round(alert['xm']['tns_redshift'],2)
        else:
            redshift = None
            
        obs_time = Time(
                    alert["diaSource"]["midpointMjdTai"], format="mjd", 
                    scale="tai").utc.iso

        # calculate magnitude
        flux = alert['diaSource']['psfFlux']
        if flux > 0:
            mag = np.round(31.4 - 2.5 * np.log10(flux), 2)
        else:
            mag = None
            
        curve_png, status_code_curve = get_curve_lsst(
            alert,
            origin="alert",
        )

        cutout, status_code_cutout = get_cutout(
            cutout=alert["cutoutScience"], gzipped=False
        )

    if topic == 'fink_early_snia_candidate_lsst':
        text = f"""
            *Object ID*: `{oid}`
            *Fink Portal*: [{'link'}](https://{survey}.fink-portal.org/{oid})
            *Topic*: `{topic}`
            *ra*: `{ra}`
            *dec*: `{dec}`
            *time of last obs (UTC)*: `{obs_time}`
            *last obs filter*:`{band}`
            *last obs mag*:`{mag}`
            *TNS name*: `{tns_name}`
            *TNS type*: `{tns_type}`
            *TNS redshift*: `{redshift}`
            *prob early SNIa*:`{prob_earlysnia}`
             """
    elif topic == 'fink_snia_in_tns_lsst':
        text = f"""
            *Object ID*: `{oid}`
            *Fink Portal*: [{'link'}](https://{survey}.fink-portal.org/{oid})
            *Topic*: `{topic}`
            *ra*: `{ra}`
            *dec*: `{dec}`
            *time of last obs (UTC)*: `{obs_time}`
            *last obs filter*:`{band}`
            *last obs mag*:`{mag}`
            *TNS name*: `{tns_name}`
            *TNS type*: `{tns_type}`
            *TNS redshift*: `{redshift}`
             """

    elif topic == 'fink_hostless_candidate_lsst':
        text = f"""
            *Object ID*: `{oid}`
            *Fink Portal*: [{'link'}](https://{survey}.fink-portal.org/{oid})
            *Topic*: `{topic}`
            *ra*: `{ra}`
            *dec*: `{dec}`
            *time of last obs (UTC)*: `{obs_time}`
            *last obs filter*:`{band}`
            *last obs mag*:`{mag}`
            *score elephant template*: `{score_hostless}`
             """

    if status_code_curve != 200:
        _LOG.warning(
            "Error {} when downloading lightcurve for object {}".format(
                status_code_curve, oid
            )
        )
    if status_code_cutout != 200:
        _LOG.warning(
            "Error {} when downloading cutout for object {}".format(
                status_code_cutout, oid
            )
        )

    msg_handler_tg(
        [(text, curve_png, cutout)],
        channel_id=channel,
        init_msg="",
        token=token,
    )


def send_to_slack(
    alert: dict, survey: str, topic: str, token: str, channel: str
) -> None:
    """Send alerts to a Slack channel

    Parameters
    ----------
    alerts: dict
        Dictionary with alert data
    survey: str
        Survey name, among ztf or lsst
    topic: str
        Topic name
    token: str
        Slack bot token
    channel: str
        Name of the Slack channel. Must start with @.

    """
    if survey == "ztf":
        oid = alert["objectId"]
        curve_png, status_code_curve = get_curve_ztf(alert, origin="alert")
        cutout, status_code_cutout = get_cutout(
            cutout=alert["cutoutScience"]["stampData"], gzipped=True
        )

    elif survey == "lsst":
        oid = alert["diaSource"]["diaObjectId"]

        src = alert["diaSource"]
        if already_sent(src["diaObjectId"], src["midpointMjdTai"], topic, app='slack'):
            return
        
        # get info in the alert package
        oid = alert["diaSource"]["diaObjectId"]
        ra = np.round(alert['diaSource']['ra'],2)
        dec = np.round(alert['diaSource']['dec'],2)
        band = alert['diaSource']['band']
        tns_type = alert['xm']['tns_type']
        tns_name = alert['xm']['tns_fullname']

        if isinstance(alert['clf']['earlySNIa_score'], float):
            prob_earlysnia = np.round(alert['clf']['earlySNIa_score'],2)
        else:
            prob_earlysnia = None

        if isinstance(alert['xm']['tns_redshift'], float):
            redshift = np.round(alert['xm']['tns_redshift'],2)
        else:
            redshift = None
            
        obs_time = Time(
                    alert["diaSource"]["midpointMjdTai"], format="mjd", 
                    scale="tai").utc.iso

        # calculate magnitude
        flux = alert['diaSource']['psfFlux']
        if flux > 0:
            mag = np.round(31.4 - 2.5 * np.log10(flux), 2)
        else:
            mag = None        
        
        curve_png, status_code_curve = get_curve_lsst(
            alert,
            origin="alert",
        )

        cutout, status_code_cutout = get_cutout(
            cutout=alert["cutoutScience"], gzipped=False
        )

    text = f"""
            *Object ID*: `{oid}`
            *Fink Portal*: [{'link'}](https://{survey}.fink-portal.org/{oid})
            *Topic*: `{topic}`
            *ra*: `{ra}`
            *dec*: `{dec}`
            *time of last obs (UTC)*: `{obs_time}`
            *last obs filter*:`{band}`
            *last obs mag*:`{mag}`
            *TNS name*: `{tns_name}`
            *TNS type*: `{tns_type}`
            *TNS redshift*: `{redshift}`
            *prob early SNIa*:`{prob_earlysnia}`
             """

    if status_code_curve != 200:
        _LOG.warning(
            "Error {} when downloading lightcurve for object {}".format(
                status_code_curve, oid
            )
        )
    if status_code_cutout != 200:
        _LOG.warning(
            "Error {} when downloading cutout for object {}".format(
                status_code_cutout, oid
            )
        )

    msg_handler_slack(
        text,
        curve_png,
        cutout,
        channel_id=channel,
        init_msg="",
        token=token,
    )
