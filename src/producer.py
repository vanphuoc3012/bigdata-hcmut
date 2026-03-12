import json
import time
import os
import random
from datetime import datetime
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from faker import Faker

fake = Faker()

def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        pass

def create_topic_if_not_exists(bootstrap_servers, topic_name):
    admin_client = AdminClient({'bootstrap.servers': bootstrap_servers})
    
    metadata = admin_client.list_topics(timeout=10)
    if topic_name in metadata.topics:
        print(f"Topic '{topic_name}' already exists.")
        return

    print(f"Topic '{topic_name}' does not exist. Creating...")
    new_topic = NewTopic(topic_name, num_partitions=3, replication_factor=1)
    
    fs = admin_client.create_topics([new_topic])
    for topic, f in fs.items():
        try:
            f.result()
            print(f"Topic '{topic}' created successfully.")
        except Exception as e:
            print(f"Failed to create topic '{topic}': {e}")

def generate_fake_row():
    # Sanitized keys from CICIDS2017 dataset
    keys = [
        "destination_port", "flow_duration", "total_fwd_packets", "total_backward_packets",
        "total_length_of_fwd_packets", "total_length_of_bwd_packets", "fwd_packet_length_max",
        "fwd_packet_length_min", "fwd_packet_length_mean", "fwd_packet_length_std",
        "bwd_packet_length_max", "bwd_packet_length_min", "bwd_packet_length_mean",
        "bwd_packet_length_std", "flow_bytes_s", "flow_packets_s", "flow_iat_mean",
        "flow_iat_std", "flow_iat_max", "flow_iat_min", "fwd_iat_total", "fwd_iat_mean",
        "fwd_iat_std", "fwd_iat_max", "fwd_iat_min", "bwd_iat_total", "bwd_iat_mean",
        "bwd_iat_std", "bwd_iat_max", "bwd_iat_min", "fwd_psh_flags", "bwd_psh_flags",
        "fwd_urg_flags", "bwd_urg_flags", "fwd_header_length", "bwd_header_length",
        "fwd_packets_s", "bwd_packets_s", "min_packet_length", "max_packet_length",
        "packet_length_mean", "packet_length_std", "packet_length_variance",
        "fin_flag_count", "syn_flag_count", "rst_flag_count", "psh_flag_count",
        "ack_flag_count", "urg_flag_count", "cwe_flag_count", "ece_flag_count",
        "down_up_ratio", "average_packet_size", "avg_fwd_segment_size",
        "avg_bwd_segment_size", "fwd_avg_bytes_bulk",
        "fwd_avg_packets_bulk", "fwd_avg_bulk_rate", "bwd_avg_bytes_bulk",
        "bwd_avg_packets_bulk", "bwd_avg_bulk_rate", "subflow_fwd_packets",
        "subflow_fwd_bytes", "subflow_bwd_packets", "subflow_bwd_bytes",
        "init_win_bytes_forward", "init_win_bytes_backward", "act_data_pkt_fwd",
        "min_seg_size_forward", "active_mean", "active_std", "active_max",
        "active_min", "idle_mean", "idle_std", "idle_max", "idle_min"
    ]
    
    row = {}
    for key in keys:
        if "flags" in key or "count" in key:
            row[key] = random.randint(0, 1)
        elif "port" in key:
            row[key] = random.randint(20, 65535)
        elif "ratio" in key:
            row[key] = round(random.uniform(0, 5), 2)
        else:
            row[key] = random.randint(0, 1000000)
            
    # Add Label
    labels = ["BENIGN", "DDoS", "PortScan", "Bot", "Infiltration", "Web Attack  Brute Force", "Web Attack  XSS", "Web Attack  Sql Injection", "FTP-Patator", "SSH-Patator"]
    row["label"] = random.choice(labels)
    
    # Metadata fields
    now = datetime.now()
    row["partition_date"] = now.strftime("%Y-%m-%d-%H")
    row["produced_at_ts"] = int(now.timestamp() * 1000)
    
    return row

def main():
    bootstrap_servers = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    topic_name = os.environ.get('KAFKA_TOPIC', 'raw-cicids')
    
    # Producer configuration
    conf = {
        'bootstrap.servers': bootstrap_servers,
        'client.id': 'cicids-fake-producer',
        'queue.buffering.max.messages': 500000,
        'linger.ms': 100,
        'batch.size': 16384 * 4
    }
    
    create_topic_if_not_exists(bootstrap_servers, topic_name)
    producer = Producer(conf)
    
    print(f"Starting fake data producer, sending to topic: {topic_name}")
    
    count = 0
    try:
        while True:
            row = generate_fake_row()
            
            msg_key = str(row.get("destination_port", "0")).encode('utf-8')
            msg_value = json.dumps(row).encode('utf-8')
            
            producer.produce(topic_name, key=msg_key, value=msg_value, callback=delivery_report)
            
            count += 1
            if count % 1000 == 0:
                producer.poll(0)
                if count % 10000 == 0:
                    print(f"Sent {count} fake messages...")
            
            # Optional: Add a small delay to simulate real-time data if needed
            time.sleep(0.001)
            
    except KeyboardInterrupt:
        print("\nProducer interrupted by user.")
    except Exception as e:
        print(f"Unexpected error: {e}")
    finally:
        producer.flush()
        print(f"Producer shut down. Total sent: {count}")

if __name__ == '__main__':
    main()
