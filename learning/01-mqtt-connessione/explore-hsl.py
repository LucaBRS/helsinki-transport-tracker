import logging
import paho.mqtt.client as mqtt
from paho.mqtt.enums import CallbackAPIVersion

ligging.basicConfig(level=logging.DEBUG, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
log = logging.getLogger(__name__)
HOST = "mqtt.hsl.fi"
PORT = 1883
PREFIX = "hfp"
VERSION = "v2"
JOURNEY_TYPE = "journey"  # the only one that can be use with no problems
TEMPORAL_TYPE = "+"  # all temporal times
EVENT_TYPE = "vp"  # simple vehicle position
TRANSPORT_MODE = 'tram'  # all transport modes
OPERATOR_ID = "+"  # all operators
VEHICLE_NUMBER = "+"  # all vehicles
ROUTE_ID = "+"  # all routes
DIRECTION_ID = "+"  # all directions
HEADSIGN = "+"  # all headings (detination name)
START_TIME = "+"  # all start times
NEXT_STOP = "+"  # all next stops
GEOHASH_LEVEL = "+"  # all geohash levels
GEOHASH = "+"  # all geohashes
SID = "+"  # all service ids

TOPIC_LIST = [PREFIX, VERSION, JOURNEY_TYPE, TEMPORAL_TYPE, EVENT_TYPE, TRANSPORT_MODE ,"#"]
TOPIC = "/"+"/".join(TOPIC_LIST)


def on_connect(client, userdata, flags, reason_code, properties):

    log.info("Connected with result code " + str(reason_code))

    client.subscribe(TOPIC)


def on_message(client, userdata, msg):

    log.info(msg.topic + " " + str(msg.payload))


mqttc = mqtt.Client(CallbackAPIVersion.VERSION2)
# mqttc.enable_logger()
mqttc.on_connect = on_connect
mqttc.on_message = on_message

mqttc.connect(HOST, PORT)

# Blocking call that processes network traffic, dispatches callbacks and
# handles reconnecting.
# Other loop*() functions are available that give a threaded interface and a
# manual interface.
mqttc.loop_forever()
