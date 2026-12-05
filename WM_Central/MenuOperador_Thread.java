import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import java.util.Scanner;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public class MenuOperador_Thread extends Thread {
    
    private String broker;

    public MenuOperador_Thread(String broker){
        this.broker = broker;
    }

    public void run(){
        while (true) {
            try{
                Properties producerProp = new Properties();
                producerProp.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, this.broker);
                producerProp.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
                producerProp.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

                KafkaProducer<String, String> producer = new KafkaProducer<>(producerProp);

                Scanner sc = new Scanner(System.in);

                while(true){
                    System.out.println("\n--- MENÚ CENTRAL ---");
                    System.out.println("1) Bloquear una WS");
                    System.out.println("2) Activar una WS");
                    System.out.println("3) Iniciar riego en una WS");
                    System.out.println("4) Revocar clave");
                    System.out.print("Opción: ");
                    String opcion = sc.nextLine();

                    if(opcion.equals("1")){
                        System.out.println("ID de la estación a bloquear (o 'TODAS' para todas): ");
                        String id = sc.nextLine();
                        
                        if(id.equals("TODAS")){
                            //String mensaje = "TODAS#BLOQUEAR";
                            /*
                            producer.send(new ProducerRecord<>("ordenes-central", mensaje));
                            producer.flush();
                            */
                            int n = WM_Central_Thread.enviarOrdenATodas(producer, "BLOQUEAR");
                            System.out.println("[WM_Central] Orden de bloqueo enviada a "+ n + " las estaciones");
                            WM_Central.registrarAuditoria("OPERACION", "BLOQUEAR_WS", "OK", "MenuOperador_Thread",
                                "TODAS", null, " ", "Orden de bloqueo enviada a " + n + " estaciones");
                        } else if (WM_Central_Thread.buscarEstadoID_BBDD(id) == null) {
                            System.out.println("[WM_Central] ERROR: la estación " + id + " no existe en la BBDD");
                            WM_Central.registrarAuditoria("ERROR", "BLOQUEAR_WS", "ERROR", "MenuOperador_Thread",
                                id, null, " ", "ERROR: la estación no existe en la BBDD");
                        } else if(WM_Central_Thread.buscarEstadoID_BBDD(id).equals("DESACTIVADA")){
                            System.out.println("[WM_Central] ERROR: la estación " + id + " está DESACTIVADA");
                            WM_Central.registrarAuditoria("ERROR", "BLOQUEAR_WS", "ERROR", "MenuOperador_Thread",
                                id, null, " ", "ERROR: la estación está desactivada");
                        } else {
                            /*
                            String mensaje = id + "#BLOQUEAR";
                            producer.send(new ProducerRecord<>("ordenes-central", mensaje));
                            producer.flush();
                            System.out.println("[WM_Central] Orden de bloqueo enviada a " + id);
                            */
                            if (WM_Central_Thread.enviarOrden(producer, id, "BLOQUEAR")) {
                                System.out.println("[WM_Central] Orden de bloqueo enviada a " + id);
                                WM_Central.registrarAuditoria("OPERACION", "BLOQUEAR_WS", "OK", "MenuOperador_Thread",
                                    id, null, " ", "Orden de bloqueo enviada desde el menú de Central");
                            }
                        }
                    }
                    else if(opcion.equals("2")){
                        System.out.println("ID de la estación a activar (o 'TODAS' para todas): ");
                        String id = sc.nextLine();

                        if(id.equals("TODAS")){
                            // Obtenemos todas las estaciones de la BBDD que pueden ser activadas
                            List<String> estacionesValidas = new ArrayList<>(WM_Central_Thread.claveSesion_estacion.keySet());

                            if (estacionesValidas == null || estacionesValidas.isEmpty()) {
                                System.out.println("[WM_Central] No hay estaciones disponibles para activar");
                                WM_Central.registrarAuditoria("ERROR", "ACTIVAR_WS", "ERROR", "MenuOperador_Thread",
                                "TODAS", " ", " ", "No hay estaciones disponibles para activar");
                            } else {
                                int totalEstaciones = estacionesValidas.size();
                                CountDownLatch latchMasivo = new CountDownLatch(totalEstaciones);

                                // Registramos el latch para cada estación individual en el mapa compartido
                                for (String estId : estacionesValidas) {
                                    WM_Central_Thread.estacionesPendientesActivacion.put(estId, latchMasivo);
                                }

                                //String mensaje = "TODAS#ACTIVAR";
                                /*
                                producer.send(new ProducerRecord<>("ordenes-central", mensaje));
                                producer.flush();
                                */
                                int n = WM_Central_Thread.enviarOrdenATodas(producer, "ACTIVAR");
                                System.out.println("[WM_Central] Orden de activación enviada a " + n + " las estaciones");

                                try {
                                    // Esperamos a que TODAS respondan o salte el timeout global (ej. 5 o 6 segundos para dar margen)
                                    boolean recibidoTodo = latchMasivo.await(6, TimeUnit.SECONDS);

                                    if (!recibidoTodo) {
                                        System.out.println("[WM_Central] ADVERTENCIA: Algunas estaciones no respondieron a la orden de activación a tiempo.");
                                        WM_Central.registrarAuditoria("ERROR", "ACTIVAR_WS", "ERROR", "MenuOperador_Thread",
                                            "TODAS", null, " ", "Algunas estaciones no respondieron a la orden de activación");
                                    } else {
                                        System.out.println("[WM_Central] Todas las estaciones (" + totalEstaciones + ") han respondido y están activas correctamente.");
                                        WM_Central.registrarAuditoria("OPERACION", "ACTIVAR_WS", "OK", "MenuOperador_Thread",
                                            "TODAS", null, " ", totalEstaciones + " estaciones confirmaron la activación"); 
                                    }
                                } catch (InterruptedException e) {
                                    System.err.println("[WM_Central] Espera masiva interrumpida.");
                                    Thread.currentThread().interrupt();
                                } finally {
                                    // Limpiamos todas del mapa
                                    for (String estId : estacionesValidas) {
                                        WM_Central_Thread.estacionesPendientesActivacion.remove(estId);
                                    }
                                }
                            }
                        } else if (WM_Central_Thread.buscarEstadoID_BBDD(id) == null) {
                            System.out.println("[WM_Central] ERROR: la estación " + id + " no existe en la BBDD");
                            WM_Central.registrarAuditoria("ERROR", "ACTIVAR_WS", "ERROR", "MenuOperador_Thread",
                                id, null, " ", "ERROR: No existe en la bbdd");
                        } else if(WM_Central_Thread.buscarEstadoID_BBDD(id).equals("DESACTIVADA")){
                            System.out.println("[WM_Central] ERROR: la estación " + id + " está DESACTIVADA");
                            WM_Central.registrarAuditoria("ERROR", "ACTIVAR_WS", "ERROR", "MenuOperador_Thread",
                                id, null, " ", "ERROR: la estación está desactivada");
                        } else {
                            CountDownLatch latch = new CountDownLatch(1);
                            WM_Central_Thread.estacionesPendientesActivacion.put(id, latch);

                            if (!WM_Central_Thread.enviarOrden(producer, id, "ACTIVAR")) {
                                WM_Central_Thread.estacionesPendientesActivacion.remove(id);
                            } else {
                                System.out.println("[WM_Central] Orden de activación enviada a " + id);

                                try {
                                    boolean recibido = latch.await(4, TimeUnit.SECONDS);

                                    if (!recibido) {
                                        System.out.println("[WM_Central] ERROR: la estación " + id + " no respondió a la orden de activación. Puede estar desconectada.");
                                        WM_Central.registrarAuditoria("ERROR", "ACTIVAR_WS", "ERROR", "MenuOperador_Thread",
                                            id, null, " ", "ERROR: la estación no respondió a la orden de activación");
                                    } else {
                                        System.out.println("[WM_Central] Estación " + id + " confirmada y activa correctamente.");
                                        WM_Central.registrarAuditoria("OPERACION", "ACTIVAR_WS", "OK", "MenuOperador_Thread",
                                            id, null, " ", "Activación confirmada por la estación");
                                    }
                                } catch (InterruptedException e) {
                                    System.err.println("[WM_Central] Espera interrumpida para la estación " + id);
                                    Thread.currentThread().interrupt();
                                } finally {
                                    WM_Central_Thread.estacionesPendientesActivacion.remove(id);
                                }
                            }
                        }
                    }
                    else if(opcion.equals("3")){
                        System.out.println("ID de la estación para ordenar riego: ");
                        String id = sc.nextLine();

                        if(id.equals("TODAS")){
                            //String mensaje = "TODAS#INICIAR_RIEGO";
                            /*
                            producer.send(new ProducerRecord<>("ordenes-central", mensaje));
                            producer.flush();
                            */
                            
                            int n = WM_Central_Thread.enviarOrdenATodas(producer, "INICIAR_RIEGO");
                            System.out.println("[WM_Central] Orden de iniciar riego enviada a " + n + " las estaciones");
                            WM_Central.registrarAuditoria("OPERACION", "REGAR_WS", "OK", "MenuOperador_Thread",
                                "TODAS", null, " ", "Orden de iniciar riego enviada a " + n + " estaciones");
                        } else if (WM_Central_Thread.buscarEstadoID_BBDD(id) == null) {
                            System.out.println("[WM_Central] ERROR: la estación " + id + " no existe en la BBDD.");
                            WM_Central.registrarAuditoria("ERROR", "REGAR_WS", "ERROR", "MenuOperador_Thread",
                                            id, null, " ", "ERROR: la estación no existe en la bbdd");
                        } else if(WM_Central_Thread.buscarEstadoID_BBDD(id).equals("DESACTIVADA")){
                            System.out.println("[WM_Central] ERROR: la estación " + id + " está DESACTIVADA");
                            WM_Central.registrarAuditoria("ERROR", "REGAR_WS", "ERROR", "MenuOperador_Thread",
                                            id, null, " ", "ERROR: la estación " + id + " está desacivada");
                        } else {
                            /*
                            String mensaje = id + "#INICIAR_RIEGO";
                            producer.send(new ProducerRecord<>("ordenes-central", mensaje));
                            producer.flush();
                            SysteWM_Central.registrarAuditoria("ERROR", "REGAR_WS", "ERROR", "MenuOperador_Thread",
                                            id, null, " ", "ERROR: la estación " + id + " está desacivada");m.out.println("[WM_Central] Orden de inicio de riego enviada a " + id);
                            */
                            if (WM_Central_Thread.enviarOrden(producer, id, "INICIAR_RIEGO")) {
                                System.out.println("[WM_Central] Orden de inicio de riego enviada a " + id);
                                WM_Central.registrarAuditoria("OPERACION", "REGAR_WS", "OK", "MenuOperador_Thread",
                                    id, null, " ", "Orden de inicio de riego enviada desde el menú de Central");
                            }
                        }
                    }
                    else if(opcion.equals("4")){
                        System.out.println("ID de la estación a restaurar: ");
                        String id = sc.nextLine();

                        if (WM_Central_Thread.buscarEstadoID_BBDD(id) == null) {
                            System.out.println("[WM_Central] ERROR: la estación " + id + " no existe en la BBDD.");
                            WM_Central.registrarAuditoria("ERROR", "REVOCACION_CLAVE", "ERROR", "MenuOperador_Thread",
                                            id, null, " ", "ERROR: la estación no existe en la bbdd");
                        } else {
                            WM_Central_Thread.revocarClaves(id);
                            System.out.println("[WM_Central] Claves de " + id + " restauradas. La estación queda FUERA_DE_SERVICIO hasta que se reautentique.");
                        }
                    }
                    else{
                        System.out.println("Opción no reconocida");
                    }
                }
            } catch (Exception e) {
                System.err.println("[WM_Central] Imposible conectar con Kafka: " + e.getMessage() + ". Reintentando en 3 s...");
                try { Thread.sleep(3000); } catch (InterruptedException ie) { Thread.currentThread().interrupt(); }
            }
        }
    }

}
