import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;


import java.time.Duration;
import java.util.Collections;
import java.util.Arrays;
import java.util.Properties;

import javax.crypto.*;

public class KafkaConsumer_Thread extends Thread{

    private String broker;

    public KafkaConsumer_Thread(String broker){
        this.broker = broker;
    }

    public void run() {


        while(true){
            try{
                Properties props = new Properties();
                props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, this.broker);
                props.put(ConsumerConfig.GROUP_ID_CONFIG, "central-group");
                props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
                props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
                props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
                props.put("enable.auto.commit", "false"); 
                KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
                consumer.subscribe(Arrays.asList("eventos-riego"));
                
                Properties producerProps = new Properties();
                producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, this.broker);
                producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
                producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

                KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps);

                System.out.println("[WM_Central] Consumidor Kafka escuchando 'eventos-riego'");

                while (true) {
                    ConsumerRecords<String, String> registros = consumer.poll(Duration.ofMillis(1000));
                    for (ConsumerRecord<String, String> registro : registros) {
                        String idClave = registro.key();
                        if (idClave == null) {
                            continue;
                        }

                        SecretKey claveSesion = WM_Central_Thread.claveSesion_estacion.get(idClave);
                        if (claveSesion == null) {
                            System.out.println("[WM_Central] Mensaje de Kafka descartado: no hay clave de sesión para " + idClave);
                            WM_Central.registrarAuditoria("SEGURIDAD", "MENSAJE_KAFKA_DESCARTADO", "ERROR", "KafkaConsumer_Thread",
                                idClave, null, " ", "Mensajes descartados: la estación no tiene clave de sesión");
                            continue;
                        }

                        String mensaje;
                        try {
                            mensaje = WM_Central_Thread.desencriptarTextoAES(claveSesion, registro.value());
                        } catch (Exception e) {
                            System.out.println("[WM_Central] Mensaje de Kafka no se puede descifrar (" + idClave + ")");
                            WM_Central.registrarAuditoria("SEGURIDAD", "MENSAJE_KAFKA_DESCARTADO", "ERROR", "KafkaConsumer_Thread",
                                idClave, null, " ", "Mensaje de Kafka no se puede descifrar (" + idClave + ")");
                            continue;
                        }
                        String[] partes = mensaje.split("#");

                        // El id dentro del mensaje debe coincidir con la clave con la que se descifró
                        if (partes.length < 2 || !partes[1].equals(idClave)) {
                            System.out.println("[WM_Central] Mensaje descartado: el id del mensaje no coincide con su clave");
                            WM_Central.registrarAuditoria("SEGURIDAD", "MENSAJE_KAFKA_DESCARTADO", "ERROR", "KafkaConsumer_Thread",
                                idClave, null, " ", "Mensaje descartado: el id del mensaje no coincide con su clave");
                            continue;
                        }

                        String tipo = partes[0];
                        if (tipo.equals("DATOS")) {
                            String id_estacion = partes[1];
                            Double caudal = Double.parseDouble(partes[2]);
                            Double volumen = Double.parseDouble(partes[3]);
                            System.out.println("[WM_Central] " + id_estacion + " regando -> Caudal: " + caudal + " L/min, Volumen: " + volumen + " L");
                            WM_Central_Thread.updateConexion_BBDD("REGANDO", id_estacion);
                            WM_Central_Thread.actualizarCaudalVolumen(id_estacion, caudal, volumen);
                        } else if (tipo.equals("FIN")) {
                            String id_estacion = partes[1];
                            String volumen_total = partes[2];
                            String motivo = partes[3];
                        
                            String id_operario = WM_Central_Thread.getOperarioActual(id_estacion);
                            
                            WM_Central.registrarAuditoria("OPERACION", "FIN_RIEGO", "OK", "KafkaConsumer_Thread",
                                id_estacion, id_operario, " ", "Volumen total: " + volumen_total +  " L, motivo: " + motivo);
                            if(motivo.equals("BLOQUEO")){
                                WM_Central_Thread.updateConexion_BBDD("FUERA_DE_SERVICIO", id_estacion);
                            } 
                            else {
                                WM_Central_Thread.finalizarRiego(producer, id_estacion);
                                //WM_Central_Thread.updateConexion_BBDD("DISPONIBLE", id_estacion);
                            }

                            if(motivo.equals("NORMAL")){
                                System.out.println("[WM_Central] " + id_estacion + " ha finalizado el riego. Volumen total: " + volumen_total + " L");
                            }
                            else{
                                System.out.println("[WM_Central] " + id_estacion + " ha sido bloqueada. Volumen total: " + volumen_total + " L");
                            }
                            WM_Central_Thread.setOperarioActual(id_estacion, null);
                            WM_Central_Thread.actualizarCaudalVolumen(id_estacion, 0.0, 0.0);

                            if (id_operario != null) {
                                String resumen = id_operario + "#" + id_estacion + "#" + volumen_total;
                                producer.send(new ProducerRecord<>("resumen-riego", resumen));
                                producer.flush();
                            }
                        }
                    }
                    consumer.commitSync(); 
                }
            } catch (Exception e) {
                System.err.println("[WM_Central] Imposible conectar con Kafka: " + e.getMessage() + ". Reintentando en 3 s");
                try { Thread.sleep(3000); } catch (InterruptedException ie) { Thread.currentThread().interrupt(); }
            }
        }
        
    }


    
}
