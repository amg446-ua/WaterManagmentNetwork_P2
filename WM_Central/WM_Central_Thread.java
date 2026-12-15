import java.lang.Exception;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.KeyFactory;
import java.security.NoSuchAlgorithmException;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.spec.MGF1ParameterSpec;
import java.security.spec.X509EncodedKeySpec;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.io.*;
import java.util.*;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
// Para la espera timeout del ws
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import javax.crypto.*;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.OAEPParameterSpec;
import javax.crypto.spec.PSource;
//import javax.swing.text.AsyncBoxView.ChildLocator;

import org.mindrot.jbcrypt.BCrypt;

public class WM_Central_Thread extends Thread {

    private Socket skCliente;
    private String broker;
    private volatile SecretKey claveSesion = null;
    private String idEstacion = null;

    // Mapa para almacenar los latches de espera por ID de estación
    public static ConcurrentHashMap<String, CountDownLatch> estacionesPendientesActivacion = new ConcurrentHashMap<>();

    // Asociar a cada estación su clave privada
    public static ConcurrentHashMap<String, SecretKey> claveSesion_estacion = new ConcurrentHashMap<>();

    public static ConcurrentHashMap<String, WM_Central_Thread> hilosEstacion = new ConcurrentHashMap<>();
    public static Set<String> estacionesRevocadas = ConcurrentHashMap.newKeySet();

    public static final String URL_BD = "jdbc:sqlite:" + System.getenv().getOrDefault("DB_PATH", "/app/data/WM.db");
    public WM_Central_Thread(Socket skCliente, String broker) {
        this.skCliente = skCliente;
        this.broker = broker;
    }

    public String leeSocket(Socket skCliente, String Cadena){
        try{
            InputStream aux = skCliente.getInputStream();
            DataInputStream flujo = new DataInputStream(aux);
            Cadena = flujo.readUTF();
        }catch(EOFException e){
            return null;
        }catch(Exception e){
            System.out.println("Error" + e.toString());
            return null;
        }

        if (claveSesion != null){
            try{
                return desencriptarTextoAES(claveSesion, Cadena);
            }catch(Exception e){
                String motivo = "Imposible conectar con " + idEstacion + ". Mensajes no comprensibles.";
                WM_Central.registrarAuditoria("SEGURIDAD", "MENSAJE_NO_DESCIFRABLE", "ERROR", "WM_Central_Thread",
                    idEstacion, null, skCliente.getInetAddress().getHostAddress(), motivo);
                System.out.println(motivo);
                this.escribirSocket(skCliente, "STATUS#ERROR#MENSAJE_NO_DESCIFRABLE");
                return null;
            }
        }
        return Cadena;
    }

    public void escribirSocket(Socket skCliente, String respuesta){
        try{
            if (claveSesion != null){
                respuesta = encriptarTextoAES(claveSesion, respuesta);
            }
            OutputStream aux = skCliente.getOutputStream();
            DataOutputStream flujo = new DataOutputStream(aux);
            flujo.writeUTF(respuesta);
        }catch(Exception e){
            System.out.println("Error" + e.toString());
        }
        return;
    }

    public boolean validarCadena(String[] partes){
        return partes.length == 4 && partes[0].equals("REGISTRO");
    }

    public String[] splitear(String Cadena){
        return Cadena.split("#");
    }

    public static String buscarEstadoID_BBDD(String id){
        var url = URL_BD;
        String sql = "SELECT estado FROM aspersores WHERE id = ?";

        try (var conn = DriverManager.getConnection(url);
            var pstmt = conn.prepareStatement(sql)) {

            pstmt.setString(1, id);

            try (var rs = pstmt.executeQuery()) {
                if (rs.next()) {
                    return rs.getString("estado"); // "DESCONECTADA", "CONECTADA", etc.
                } else {
                    return null; // el id no existe en la BD
                }
            }

        } catch (SQLException e) {
            System.err.println("ERROR consultando BD: " + e.getMessage());
            return null;
        }
    }

    public static void updateConexion_BBDD(String estado, String id){
        String anterior = buscarEstadoID_BBDD(id);
        var url = URL_BD;
        var sql = "UPDATE aspersores SET estado = ? WHERE id = ?";

        try(var conn = DriverManager.getConnection(url); var pstmt = conn.prepareStatement(sql)){
            pstmt.setString(1, estado);
            pstmt.setString(2, id);

            int filas = pstmt.executeUpdate();
            if (filas == 0) {
                System.out.println("Aviso: no se actualizó ninguna fila para id=" + id);
            }else if (anterior != null && !anterior.equals(estado)) {
                WM_Central.registrarAuditoria("OPERACION", "CAMBIO_ESTADO", "OK", "WM_Central_Thread",
                    id, null, " ", anterior + " -> " + estado);
            }

        }catch (SQLException e) {
            System.err.println(e.getMessage());
        }
    }

    public static void setOperarioActual(String id, String operador){
        var url = URL_BD;
        var sql = "UPDATE aspersores SET operario_actual = ? WHERE id = ?";

        try(var conn = DriverManager.getConnection(url); var pstmt = conn.prepareStatement(sql)){
            pstmt.setString(1, operador);
            pstmt.setString(2, id);
            pstmt.executeUpdate();
        }catch (SQLException e) {
            System.err.println("Error actualizando operario_actual: " + e.getMessage());
        }
    }

    public static String getOperarioActual(String id_estacion) {
        String url = URL_BD;
        String sql = "SELECT operario_actual FROM aspersores WHERE id = ?";
        try (var conn = DriverManager.getConnection(url);
            var pstmt = conn.prepareStatement(sql)) {
            pstmt.setString(1, id_estacion);
            try (var rs = pstmt.executeQuery()) {
                if (rs.next()) {
                    return rs.getString("operario_actual");
                }
                return null;
            }
        } catch (SQLException e) {
            System.err.println("Error leyendo operario_actual: " + e.getMessage());
            return null;
        }
    }

    public static boolean validarOperator(String id_operario){

        String url = URL_BD;
        String sql = "SELECT id from operarios where id = ?";

        try(var conn = DriverManager.getConnection(url); var pstmt = conn.prepareStatement(sql)){

            pstmt.setString(1, id_operario);

            try (var rs = pstmt.executeQuery()) {
                return rs.next();   // Si no hay fila devuelve false, si no trues
            }

        } catch (SQLException e) {
            System.err.println("Error leyendo operario_actual: " + e.getMessage());
            return false;
        }
    }

    public static void actualizarCaudalVolumen(String id_estacion, double caudal, double volumen){
        String url = URL_BD;
        String sql = "UPDATE aspersores SET caudal_actual = ?, volumen_actual = ? WHERE id = ?";
        try (var conn = DriverManager.getConnection(url);
            var pstmt = conn.prepareStatement(sql)) {
            pstmt.setDouble(1, caudal);
            pstmt.setDouble(2, volumen);
            pstmt.setString(3, id_estacion);
            pstmt.executeUpdate();
        } catch (SQLException e) {
            System.err.println("Error actualizando caudal/volumen: " + e.getMessage());
        }
    }

    
    public static void actualizarUbicacion(String id_estacion, String direccion, String ubicacion){
        String url = URL_BD;
        String sql = "UPDATE aspersores SET ubicacion = ?, direccion = ? WHERE id = ?";
        try (var conn = DriverManager.getConnection(url);
            var pstmt = conn.prepareStatement(sql)) {
            pstmt.setString(1, ubicacion);
            pstmt.setString(2, direccion);
            pstmt.setString(3, id_estacion);
            pstmt.executeUpdate();
        } catch (SQLException e) {
            System.err.println("Error actualizando ubicación: " + e.getMessage());
        }
    }

    public static void resetearWS(String id_ws) {
        String url = URL_BD;
        String sql = "UPDATE aspersores SET operario_actual = ?, caudal_actual = ?, volumen_actual = ? WHERE id = ?";

        try (var conn = DriverManager.getConnection(url); var pstmt = conn.prepareStatement(sql)) {
            
            pstmt.setString(1, null);
            pstmt.setDouble(2, 0.0);
            pstmt.setDouble(3, 0.0);
            pstmt.setString(4, id_ws);
        
            int filasAfectadas = pstmt.executeUpdate();
            
            if (filasAfectadas > 0) {
                System.out.println("Aspersor con ID '" + id_ws + "' reseteado correctamente.");
            } else {
                System.out.println("Aviso: No se encontró ningún aspersor con el ID '" + id_ws + "'.");
            }
            
        } catch (SQLException e) {
            System.err.println("ERROR reseteando aspersor: " + e.getMessage());
        }
    }

    public static List<String> obtenerEstacionesActivables() {
        String url = URL_BD;
        String sql = "SELECT id FROM aspersores WHERE estado != 'DESACTIVADA'";
        List<String> estaciones = new ArrayList<>();

        try (var conn = DriverManager.getConnection(url);
            var pstmt = conn.prepareStatement(sql);
            var rs = pstmt.executeQuery()) {

            while (rs.next()) {
                estaciones.add(rs.getString("id"));
            }

        } catch (SQLException e) {
            System.err.println("ERROR obteniendo estaciones activables: " + e.getMessage());
        }

        return estaciones;
    }

    /*
    ######################################################################
    ######################################################################
    ##                           PRÁCTICA 2                             ##
    ######################################################################
    ######################################################################
    */

    public static String getUbicacionWS(String estacion_id){
        String url = URL_BD;
        String sql = "SELECT ubicacion FROM aspersores WHERE id = ?";

        try(var conn = DriverManager.getConnection(url); var pstmt = conn.prepareStatement(sql)){
            pstmt.setString(1, estacion_id);
            try (var rs = pstmt.executeQuery()) {
                if (rs.next()) {
                    return rs.getString("ubicacion");
                }
                return null;
            }
        }catch (SQLException e) {
            System.err.println("Error leyendo la estación: " + e.getMessage());
            return null;
        }
    }

    public static String getDireccionWS(String estacion_id){
        String url = URL_BD;
        String sql = "SELECT direccion FROM aspersores WHERE id = ?";

        try(var conn = DriverManager.getConnection(url); var pstmt = conn.prepareStatement(sql)){
            pstmt.setString(1, estacion_id);
            try (var rs = pstmt.executeQuery()) {
                if (rs.next()) {
                    return rs.getString("direccion");
                }
                return null;
            }
        }catch (SQLException e) {
            System.err.println("Error leyendo la estación: " + e.getMessage());
            return null;
        }
    }

    public static boolean validarEstacion(String estacion_id, String token) {
        String sql = "SELECT token_hash, token_expira FROM aspersores WHERE id = ? AND token_hash IS NOT NULL";
        try (Connection con = DriverManager.getConnection(URL_BD); PreparedStatement ps = con.prepareStatement(sql)) {
            ps.setString(1, estacion_id);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return false;                      // no existe o no tiene token
                }
                String hash = rs.getString(1).replaceFirst("^\\$2b\\$", "\\$2a\\$");
                long expira = rs.getLong(2);
                if (System.currentTimeMillis() / 1000 > expira) {
                    return false;                      // token caducado
                }
                return BCrypt.checkpw(token, hash);
            }
        } catch (SQLException e) {
            System.out.println("[Central] Error validando estación: " + e.getMessage());
            return false;
        }
    }

    public static boolean tokenCaducado(String estacion_id, String token) {
        String sql = "SELECT token_hash, token_expira FROM aspersores WHERE id = ? AND token_hash IS NOT NULL";
        try (Connection con = DriverManager.getConnection(URL_BD); PreparedStatement ps = con.prepareStatement(sql)) {
            ps.setString(1, estacion_id);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return false;
                }
                // Python genera el hash con $2b$ y jBCrypt solo entiende $2a$
                String hash = rs.getString(1).replaceFirst("^\\$2b\\$", "\\$2a\\$");
                long expira = rs.getLong(2);
                return BCrypt.checkpw(token, hash) && System.currentTimeMillis() / 1000 > expira;
            }
        } catch (SQLException e) {
            return false;
        }
    }

    /*
        Generamos la clave para realizar el cifrado y descifrado de los datos
    */
    public static SecretKey generarClaveAES() throws NoSuchAlgorithmException {
        KeyGenerator keyGen = KeyGenerator.getInstance("AES");
        keyGen.init(256);
        return keyGen.generateKey();
    }

    /*
        Cifrar la clave de sesión mediante la clave pública 
    */
    public static String cifrarConClavePublica(PublicKey clavePublica, byte[] claveSesion) throws Exception{
        Cipher cipher = Cipher.getInstance("RSA/ECB/OAEPPadding");
        OAEPParameterSpec oaepParams = new OAEPParameterSpec("SHA-256", "MGF1", MGF1ParameterSpec.SHA256, PSource.PSpecified.DEFAULT);

        cipher.init(Cipher.ENCRYPT_MODE, clavePublica, oaepParams);

        return Base64.getEncoder().encodeToString(cipher.doFinal(claveSesion));
    }


    /*
        Descifrar mensaje cifrado con AES-GCM pasado por socket desde Monitor
    */
    public static String desencriptarTextoAES(SecretKey claveSesion, String texto) throws Exception{
        byte[] datos = Base64.getDecoder().decode(texto);
        byte[] nonce = Arrays.copyOfRange(datos, 0, 12);
        byte[] cifrado = Arrays.copyOfRange(datos, 12, datos.length);
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init( Cipher.DECRYPT_MODE,
                claveSesion,
                new GCMParameterSpec( 128, nonce ));
        byte[] plainBytes = cipher.doFinal(cifrado);
        return new String(plainBytes, StandardCharsets.UTF_8);
    }

    /*
        Encriptar mensaje con clave de sesión para pasarlo a Monitor
    */
    public static String encriptarTextoAES(SecretKey claveSesion, String texto) throws Exception{
        byte[] nonce = new byte[12];
        new SecureRandom().nextBytes(nonce); // Rellenamos arreglo de bytes con datos criptográficos seguros
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(Cipher.ENCRYPT_MODE, claveSesion, new GCMParameterSpec(128, nonce));

        byte[] cipherText = cipher.doFinal(texto.getBytes(StandardCharsets.UTF_8));
        ByteBuffer buffer = ByteBuffer.allocate(nonce.length + cipherText.length); // nonce + texto cifrado (que en GCM ya incluye la etiqueta de autenticación al final)
        buffer.put(nonce);
        buffer.put(cipherText);

        return Base64.getEncoder().encodeToString(buffer.array());
    }
    
    public static boolean enviarOrden(KafkaProducer<String, String> producer, String estacion_id, String orden){
        SecretKey clave = claveSesion_estacion.get(estacion_id);
        if(clave == null){
            System.out.println("[WM_Central] Orden no enviada: " + estacion_id + " no tiene clave de sesión");
            WM_Central.registrarAuditoria("ERROR", "ORDEN_ENVIADA", "ERROR", "WM_Central_Thread",
                estacion_id, null, " ", "Orden " + orden + " no enviada: sin clave de sesión");
            return false;
        }
        try{
            String texto_cifrado = encriptarTextoAES(clave, estacion_id + "#" + orden);
            producer.send(new ProducerRecord<>("ordenes-central", estacion_id, texto_cifrado));
            producer.flush();
            WM_Central.registrarAuditoria("OPERACION", "ORDEN_ENVIADA", "OK", "WM_Central_Thread",
                estacion_id, null, " ", "Orden enviada: " + orden);
            return true;
        }catch (Exception e) {
            String motivo = "[WM_Central] Error cifrando la orden:";
            System.out.println(motivo + " " + e.getMessage());
            WM_Central.registrarAuditoria("ERROR", "ORDEN_ENVIADA", "ERROR", "WM_Central_Thread",
                estacion_id, null, " ", "Error cifrando la orden " + orden + ": " + e.getMessage());
            return false;
        }
    }

    public static int enviarOrdenATodas(KafkaProducer<String, String> producer, String orden){
        int enviadas = 0;
        for(String id : claveSesion_estacion.keySet()){
            if(enviarOrden(producer, id, orden))
                enviadas++;
        }
        return enviadas;
    }

    public static void revocarClaves(String estacion_id){
        estacionesRevocadas.add(estacion_id);
        claveSesion_estacion.remove(estacion_id);

        updateConexion_BBDD("FUERA_DE_SERVICIO", estacion_id);
        WM_Central.registrarAuditoria("SEGURIDAD", "REVOCACION_CLAVE", "OK", "WM_Central_Thread",
            estacion_id, null, " ", "Clave de sesión revocada; estación FUERA_DE_SERVICIO");

        WM_Central_Thread hilo = hilosEstacion.get(estacion_id);
        if(hilo != null){
            hilo.cerrarPorRevocacion();
        }
    }

    public void cerrarPorRevocacion(){
        try{
            escribirSocket(skCliente, "STATUS#REVOCADA");
            claveSesion = null;
            skCliente.close();
        }catch(Exception e){
            System.out.println("Error cerrando la conexión: " + e.getMessage());
        }
    }

    public static final Set<String> estacionesConAlertaClima = ConcurrentHashMap.newKeySet(); // Alerta de ahora
    public static final Set<String> estacionesParadasPorClima = ConcurrentHashMap.newKeySet(); // Se paró por clima

    public static synchronized void alertaClima(KafkaProducer<String, String> producer, String estacion_id){
        estacionesConAlertaClima.add(estacion_id);
        String estado = buscarEstadoID_BBDD(estacion_id);

        if("REGANDO".equals(estado)){
            System.out.println("[WM_CENTRAL] La estación: " + estacion_id + " está regando. Se parará cuando finalice");
        }
        else if("DISPONIBLE".equals(estado)){
            updateConexion_BBDD("FUERA_DE_SERVICIO", estacion_id);
            estacionesParadasPorClima.add(estacion_id);
            enviarOrden(producer, estacion_id, "BLOQUEAR");
            System.out.println("[WM_Central] La estación: " + estacion_id + " ha sido parada por el clima (FUERA_DE_SERVICIO)");
        }
    }

    public static synchronized void finalizarRiego(KafkaProducer<String, String> producer, String estacion_id){
        if(estacionesConAlertaClima.contains(estacion_id)){
            updateConexion_BBDD("FUERA_DE_SERVICIO", estacion_id);
            estacionesParadasPorClima.add(estacion_id);
            enviarOrden(producer, estacion_id, "BLOQUEAR");
            System.out.println("[WM_Central] La estación: " + estacion_id + " ha sido parada por el clima (FUERA_DE_SERVICIO)");
        } else{
            updateConexion_BBDD("DISPONIBLE", estacion_id);
        }
        
    }

    public static synchronized void cancelarAlertaClima(KafkaProducer<String, String> producer, String estacion_id){
        estacionesConAlertaClima.remove(estacion_id);

        if(estacionesParadasPorClima.remove(estacion_id) && !estacionesRevocadas.contains(estacion_id) 
            && "FUERA_DE_SERVICIO".equals(buscarEstadoID_BBDD(estacion_id))){
            
            updateConexion_BBDD("DISPONIBLE", estacion_id);
            enviarOrden(producer, estacion_id, "ACTIVAR");
            System.out.println("[WM_Central] La estación: " + estacion_id + " ha sido restaurada (DISPONIBLE)");
        }
    }

    public void run(){
        String Cadena = "";
        String respuesta = "";
        String registro = "";
        String id_estacion = "";
        String credencial = "";
        String clave_publica = "";

        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, this.broker);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        KafkaProducer<String, String> producer = null;
        
        try {
            producer = new KafkaProducer<>(producerProps);
        } catch (Exception e) {
            String motivo = "[WM_Central] Imposible conectar con Kafka:";
            System.err.println(motivo + " " + e.getMessage());
        }


        try{
            Cadena = this.leeSocket(skCliente, Cadena);

            if(Cadena == null){
                skCliente.close();
                return;
            }
            String[] partes = this.splitear(Cadena);

            if(!validarCadena(partes)){
                respuesta = "STATUS#ERROR#Formato de trama invalido";
                //System.out.println("Trama invalida recibida: " + Cadena);
                WM_Central.registrarAuditoria("SEGURIDAD", "AUTENTICACION_WS", "ERROR", "WM_Central_Thread",
                    " ", null, skCliente.getInetAddress().getHostAddress(), "Trama de registro con formato inválido");
                this.escribirSocket(skCliente, respuesta);
                skCliente.close();
                return;
            }

            else{
                registro = partes[0];
                id_estacion = partes[1];
                credencial = partes[2];
                clave_publica = partes[3];

                this.idEstacion = id_estacion;

                byte[] c_publica = Base64.getDecoder().decode(clave_publica);

                // Validación de la credencial
                if (tokenCaducado(id_estacion, credencial)) {
                    respuesta = "STATUS#ERROR#TOKEN_CADUCADO";
                    WM_Central.registrarAuditoria("SEGURIDAD", "AUTENTICACION_WS", "ERROR", "WM_Central_Thread",
                        id_estacion, null, skCliente.getInetAddress().getHostAddress(), "Token caducado");
                    this.escribirSocket(skCliente, respuesta);
                    skCliente.close();
                    return;
                }
                if(validarEstacion(id_estacion, credencial)){
                    String estado = buscarEstadoID_BBDD(partes[1]);

                    if(estado == null || !(estado.equals("DESCONECTADA") || estacionesRevocadas.contains(id_estacion))){
                        respuesta = "STATUS#ERROR#El aspersor ya estaba conectado";
                        WM_Central.registrarAuditoria("SEGURIDAD", "AUTENTICACION_WS", "ERROR", "WM_Central_Thread",
                            id_estacion, null, skCliente.getInetAddress().getHostAddress(), "El aspersor ya estaba conectado");
                        this.escribirSocket(skCliente, respuesta); 
                        skCliente.close();
                        return;
                    }
                    estacionesRevocadas.remove(id_estacion);

                    String ubicacion = getUbicacionWS(id_estacion);
                    String direccion = getDireccionWS(id_estacion);
                    System.out.println(registro + " ID_ESTACION: " + id_estacion + ", UBICACIÓN: " + ubicacion);
                    
                    /*
                    Generar la clave del cifrado simétrico y cifrarlo para mandarlo a Monitor
                    */
                    SecretKey clave = generarClaveAES();
                    PublicKey publicaMonitor = KeyFactory.getInstance("RSA").generatePublic(new X509EncodedKeySpec(c_publica));
                    String claveCifrada = cifrarConClavePublica(publicaMonitor, clave.getEncoded());
                    
                    claveSesion_estacion.put(id_estacion, clave);
                    hilosEstacion.put(id_estacion, this);

                    respuesta = "STATUS#OK#" + claveCifrada;
                    escribirSocket(skCliente, respuesta);

                    claveSesion = clave;  
                    WM_Central.registrarAuditoria("SEGURIDAD", "AUTENTICACION_WS", "OK", "WM_Central_Thread",
                        id_estacion, null, skCliente.getInetAddress().getHostAddress(), "Estación autenticada y clave de sesión establecida");
                    WM_Central_Thread.actualizarUbicacion(id_estacion, direccion, ubicacion);
                    //estado = "DISPONIBLE";
                    //updateConexion_BBDD(estado, id_estacion);
                    
                    for(;;){
                        Cadena = "";
                        Cadena = this.leeSocket(skCliente, Cadena);
                        // System.out.println("Cadena: " + Cadena);
                        
                        if(Cadena == null || Cadena.isEmpty()) {
                            System.out.println("La estación " + id_estacion + " se ha desconectado.");

                            String estadoAnterior = buscarEstadoID_BBDD(id_estacion);
                            String operarioAnterior = getOperarioActual(id_estacion);
                            
                            WM_Central.registrarAuditoria("OPERACION", "DESCONEXION_WS", "OK", "WM_Central_Thread",
                                id_estacion, operarioAnterior, skCliente.getInetAddress().getHostAddress(),
                                "Estación desconectada (estado anterior: " + estadoAnterior + ")");

                            if (!estacionesRevocadas.contains(id_estacion)){
                                updateConexion_BBDD("DESCONECTADA", id_estacion);
                            }
                            resetearWS(id_estacion);
                            claveSesion_estacion.remove(id_estacion);
                            hilosEstacion.remove(id_estacion, this);
                            if("REGANDO".equals(estadoAnterior) && operarioAnterior != null){
                                setOperarioActual(id_estacion, operarioAnterior);
                            }

                            break;
                        }
                        else if(Cadena.contains("CONNECT")){
                            String[] partesAlerta = this.splitear(Cadena);
                            System.out.println(partesAlerta[2]);
                            if(partesAlerta[2].equals("DISPONIBLE")){
                                System.out.println("MODO DISPONIBLE " + id_estacion);
                                updateConexion_BBDD("DISPONIBLE", id_estacion);
                                this.escribirSocket(skCliente, "ACK#DISPONIBILIDAD_RECIBIDA");

                                // Comprobamos si hay una espera activa para esta estación y la liberamos
                                CountDownLatch latch = estacionesPendientesActivacion.get(id_estacion);
                                if (latch != null) {
                                    latch.countDown(); // Despierta al menú que estaba esperando
                                }
                            }
                            else if(partesAlerta[2].equals("FUERA_DE_SERVICIO")){
                                System.out.println("MODO FUERA DE SERVICIO " + id_estacion);
                                updateConexion_BBDD("FUERA_DE_SERVICIO", id_estacion);
                                this.escribirSocket(skCliente, "ACK#BLOQUEO_RECIBIDO");
                            }
                        }
                        else if(Cadena.contains("ALERT")){
                            String[] partesAlerta = this.splitear(Cadena);
                            // Trama esperada = ALERT#id#FUGA
                            if(partesAlerta[2].equals("FUGA")){
                                String motivo = "ALERTA DE FUGA Estación:";
                                System.out.println(motivo + " " + id_estacion);
                                
                                updateConexion_BBDD("FUGA", id_estacion);
                                String id_operario = getOperarioActual(id_estacion);
                                WM_Central.registrarAuditoria("OPERACION", "FUGA", "ERROR", "WM_Central_Thread",
                                    id_estacion, id_operario, skCliente.getInetAddress().getHostAddress(), "Alerta de fuga recibida de la estación");
                                if (id_operario != null) {
                                    String aviso = id_operario + "#" + id_estacion + "#AVERIA: estación fuera de servicio por fuga";
                                    if (producer != null) {
                                        producer.send(new ProducerRecord<>("resumen-riego", aviso));
                                        producer.flush();
                                        System.out.println("[WM_Central] Aviso de fuga enviado a operario " + id_operario);
                                    } else {
                                        System.err.println("[WM_Central] Imposible avisar al operario: Kafka no disponible");
                                    }
                                    resetearWS(id_estacion);
                                }

                                this.escribirSocket(skCliente, "ACK#FUGA_RECIBIDA");
                            }
                            else if(partesAlerta[2].equals("DESCONECTADA")){
                                System.out.println("ALERTA DE DESCONEXIÓN Estación: " + id_estacion);
                                updateConexion_BBDD("DESCONECTADA", id_estacion);
                                resetearWS(id_estacion);
                                claveSesion_estacion.remove(id_estacion);
                            }
                        }
                    }
                }else{
                    String motivo = "Credenciales incorrectas. No se ha podido registrar";
                    WM_Central.registrarAuditoria("SEGURIDAD", "AUTENTICACION_WS", "ERROR", "WM_Central_Thread",
                        id_estacion, null, skCliente.getInetAddress().getHostAddress(), motivo);
                    System.err.println(motivo);
                    respuesta = "STATUS#ERROR#Credenciales inválidas";
                    this.escribirSocket(skCliente, respuesta);
                    skCliente.close();
                    return;
                }

                
                skCliente.close();

            }

            //this.escribirSocket(skCliente, respuesta);

            
        }catch(Exception e){
            System.out.println("Error: " + e.toString());
        }

    }

}