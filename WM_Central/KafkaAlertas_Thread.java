import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;


import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class KafkaAlertas_Thread extends Thread{
    private String broker;

    public KafkaAlertas_Thread(String broker){
        this.broker = broker;
    }

    public void run(){
        while(true){
            try{
                Properties props = new Properties();
                props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, this.broker);
                props.put(ConsumerConfig.GROUP_ID_CONFIG, "central-alertas-group");
                props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
                props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
                props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");

                KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
                consumer.subscribe(Collections.singleton("alertas-clima"));

                Properties producerProps = new Properties();
                producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, this.broker);
                producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
                producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
                KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps);


                System.out.println("[WM_Central] Escuchando 'alertas-clima'");

                while(true){
                    ConsumerRecords<String, String> registros = consumer.poll(Duration.ofMillis(1000));

                    for(ConsumerRecord<String, String> registro : registros){
                        String[] partes = registro.value().split("#", 3);
                        String id_estacion = partes[0];
                        if(partes.length < 2){
                            System.out.println("[WM_Central] La alerta ha sido mal formada: " + registro.value());
                            WM_Central.registrarAuditoria("ERROR", "ALERTA_CLIMA", "ERROR", "KafkaAlertas_Thread",
                                id_estacion, null, " ", "La alerta ha sido mal formada");
                            continue;
                        }

                        //String id_estacion = partes[0];
                        String accion = partes[1];
                        String motivo = "";
                        if(partes.length > 2)
                            motivo = partes[2];

                        if(accion.equals("ALERTA")){
                            System.out.println("[WM_Central] ALERTA CLIMÁTICA en: " + id_estacion + " por " + motivo);
                            WM_Central.registrarMensajes_WMW("ALERTA", id_estacion, motivo);
                            WM_Central.registrarAuditoria("OPERACION", "ALERTA_CLIMA", "OK", "KafkaAlertas_Thread",
                                id_estacion, null, " ", "Alerta climática recibida: " + motivo);
                            WM_Central_Thread.alertaClima(producer, id_estacion);
                        }
                        else if(accion.equals("CANCELAR")){
                            System.out.println("[WM_Central] Alerta cancelada en: " + id_estacion);
                            WM_Central.registrarMensajes_WMW("CANCELACION", id_estacion, "");
                            WM_Central.registrarAuditoria("OPERACION", "CANCELAR_ALERTA_CLIMA", "OK", "KafkaAlertas_Thread",
                                id_estacion, null, " ", "Alerta climática cancelada: " + motivo);
                            WM_Central_Thread.cancelarAlertaClima(producer, id_estacion);
                        }
                        else {
                            System.out.println("[WM_Central] Alerta desconocida: " + accion);
                            WM_Central.registrarAuditoria("ERROR", "ALERTA_CLIMA", "ERROR", "KafkaAlertas_Thread",
                                    id_estacion, null, " ", "Alerta desconocida");
                        }
                    }
                }

            }catch(Exception e){
                System.err.println("[WM_Central] No se ha podido conectar con kafka " + e.getMessage());
                try { Thread.sleep(3000); } catch (InterruptedException ie) { Thread.currentThread().interrupt(); }
            }
            
        }
    }
}
