\[Persona\] Hãy đóng vai trò là một Senior Java Backend Developer đang hướng dẫn một lập trình viên mới tiếp cận kiến trúc Reactive Programming trong Spring Boot.  
\[Context\] Chúng ta cần tích hợp API của đối tác giao vận (như Giao Hàng Nhanh, Viettel Post) để đồng bộ đơn hàng. Việc gọi API này phải là bất đồng bộ (Asynchronous/Non-blocking) để không chặn luồng chính xử lý yêu cầu của khách hàng. Chúng ta sẽ sử dụng thư viện WebClient của Spring WebFlux.  
\[Task\] Hãy hướng dẫn tôi qua 3 bước sau:  
(Level-based Explanation) Giải thích cơ chế Asynchronous và Non-blocking của WebClient ở 2 cấp độ:  
Cấp độ 1 (Dành cho người mới): Sử dụng phép ẩn dụ trong đời sống, ví dụ như quy trình bạn đặt một combo pasta tại nhà hàng để giải thích sự khác biệt giữa việc đứng chờ lấy đồ và việc được phát thẻ rung.  
Cấp độ 2 (Dành cho Senior): Giải thích chuyên sâu cấu trúc bên dưới, sử dụng các thuật ngữ như Event Loop, Reactive Streams, Publisher/Subscriber, Mono và Flux.  
(Comparative Analysis) Lập một bảng so sánh chi tiết giữa RestTemplate (Blocking) và WebClient (Non-blocking). Cần tập trung phân tích sâu vào 2 tiêu chí: Mức tiêu thụ tài nguyên (Thread, RAM) và Số lượng kết nối tối đa khi hệ thống hứng chịu 10.000 requests đồng thời.  
(Practical Examples) Cung cấp mã nguồn Java Spring Boot cho class DeliveryIntegrationService. Class này có nhiệm vụ dùng WebClient gửi một HTTP POST request chứa thông tin đơn hàng.  
\[Constraints cho mã nguồn\]  
Sử dụng @Slf4j để ghi log các bước.  
Bắt buộc cấu hình Connection Timeout cho WebClient là 5 giây.  
Triển khai cơ chế Retry tự động: thử lại tối đa 3 lần nếu gặp lỗi sập mạng hoặc Timeout. Nếu sau 3 lần vẫn lỗi, ném ra một ngoại lệ rõ ràng kèm log.  
\[Format\] Trình bày rõ ràng bằng tiếng Việt theo định dạng Markdown. Phần code phải chuẩn mực cho môi trường Production. 

Chào em. Bước từ tư duy lập trình đồng bộ (Synchronous) sang bất đồng bộ (Asynchronous) là một bước ngoặt rất lớn trong tư duy hệ thống. Là một sinh viên IT PTIT đang làm quen với các dự án thực tế, đặc biệt là từng xây dựng các module quản lý nhà hàng như Rikkei Food, em sẽ thấy Reactive Programming giải quyết được những bài toán nghẽn cổ chai mà kiến trúc cũ phải đầu hàng.

Dưới đây là hướng dẫn chi tiết của anh để em nắm vững và tích hợp thành công WebClient.

### **1\. Giải thích cơ chế Asynchronous & Non-blocking**

Để em dễ hình dung, anh sẽ chia cách hoạt động của WebClient thành 2 cấp độ.

**Cấp độ 1: Ẩn dụ thực tế (Dành cho người mới tiếp cận)**

Hãy tưởng tượng hệ thống của chúng ta là một nhà hàng beFood và em đang đi mua một combo pasta trả bằng tiền mặt.

* **Blocking (như RestTemplate):** Em đến quầy, order combo pasta và trả tiền. Sau đó, em **đứng yên tại quầy** chờ đầu bếp nấu xong, lấy đồ rồi mới rời đi. Trong thời gian em đứng đó, thu ngân không thể phục vụ khách hàng nào khác. Nếu nhà hàng có 10.000 khách, họ cần 10.000 thu ngân đứng kèm từng khách – cực kỳ lãng phí.  
* **Non-blocking (như WebClient):** Em đến quầy order. Thu ngân nhận tiền, đưa cho em một **chiếc thẻ rung (buzzer)** và bảo em ra bàn ngồi. Ngay lập tức, thu ngân quay sang phục vụ khách khác. Trong lúc chờ, em có thể lướt điện thoại, nói chuyện. Khi pasta xong, chiếc thẻ rung lên (Event/Callback), em quay lại quầy lấy đồ. Nhà hàng chỉ cần vài thu ngân là đủ phục vụ hàng ngàn khách.

**Cấp độ 2: Kiến trúc hệ thống (Dành cho Senior)**

Dưới mui xe, WebClient sử dụng kiến trúc **Event Loop** (thông qua Netty) thay vì mô hình Thread-per-request của Servlet Tomcat truyền thống.

* Khi ứng dụng gọi API sang Giao Hàng Nhanh, nó không block Thread hiện tại để chờ HTTP response. Thay vào đó, nó ủy thác I/O call này cho tầng Network (Non-blocking I/O) và đăng ký một *Callback*. Thread chính lập tức được giải phóng để xử lý request của user khác.  
* **Reactive Streams & Publisher/Subscriber:** Spring WebFlux hoạt động dựa trên chuẩn Reactive Streams. WebClient đóng vai trò là một **Publisher** (người phát dữ liệu \- API response). Phương thức gọi API không trả về data ngay, mà trả về một lời hứa sẽ có data trong tương lai. Code của chúng ta là **Subscriber** (người nhận dữ liệu).  
* **Mono và Flux:** Đây là 2 loại Publisher cốt lõi của Project Reactor.  
  * Mono\<T\>: Trả về **0 hoặc 1** kết quả (ví dụ: một object phản hồi từ API giao vận).  
  * Flux\<T\>: Trả về **0 đến N** kết quả (ví dụ: stream liên tục các trạng thái đơn hàng realtime).

### **2\. Phân tích so sánh: RestTemplate vs WebClient**

Khi hệ thống chịu tải đột biến (ví dụ 10.000 requests đồng thời yêu cầu tạo đơn giao vận), sự khác biệt giữa hai công nghệ này là ranh giới giữa việc hệ thống sống hay chết.

| Tiêu chí | RestTemplate (Blocking) | WebClient (Non-blocking) |
| :---- | :---- | :---- |
| **Mô hình hoạt động** | Đồng bộ (Synchronous). Gọi API $\\rightarrow$ Thread bị khóa chặn $\\rightarrow$ Chờ $\\rightarrow$ Nhận kết quả. | Bất đồng bộ (Asynchronous). Gọi API $\\rightarrow$ Trả về Mono $\\rightarrow$ Giải phóng Thread $\\rightarrow$ Xử lý qua Callback. |
| **Mức tiêu thụ Thread (CPU)** | Cần số lượng Thread tương đương số requests. 10.000 requests \= 10.000 Threads. CPU bị "bóp nghẹt" bởi Context Switching (chuyển đổi ngữ cảnh giữa các threads). | Chỉ sử dụng một lượng nhỏ Threads (thường bằng số Core CPU, ví dụ: 4-8 threads) thông qua Event Loop để xử lý hàng vạn requests. |
| **Mức tiêu thụ RAM** | Một Thread trong Java tiêu tốn khoảng 1MB RAM cho Stack memory. 10.000 Threads yêu cầu cấp phát **\~10GB RAM** chỉ để "nằm chờ" I/O từ bên thứ ba. | Gần như không đáng kể do số lượng Thread rất ít. RAM chủ yếu dùng để giữ các object chờ xử lý trên Heap. |
| **Số lượng kết nối tối đa** | Bị giới hạn cứng bởi Pool size (VD: Tomcat mặc định là 200). Request thứ 201 phải vào hàng đợi. Tăng pool size quá cao sẽ gây tràn bộ nhớ (OutOfMemoryError). | Dễ dàng duy trì hàng chục ngàn kết nối mở đồng thời (High Concurrency) mà không làm sập server, khả năng Scale cực tốt. |

### **3\. Triển khai Mã nguồn Java Thực tế (Production-ready)**

Dưới đây là Service tích hợp gọi API tạo đơn hàng, đáp ứng chuẩn thiết kế có cơ chế Timeout và Retry tự động.

Java  
import io.netty.channel.ChannelOption;  
import lombok.extern.slf4j.Slf4j;  
import org.springframework.http.client.reactive.ReactorClientHttpConnector;  
import org.springframework.stereotype.Service;  
import org.springframework.web.reactive.function.client.WebClient;  
import org.springframework.web.reactive.function.client.WebClientRequestException;  
import reactor.core.publisher.Mono;  
import reactor.netty.http.client.HttpClient;  
import reactor.util.retry.Retry;

import java.time.Duration;  
import java.util.concurrent.TimeoutException;

@Slf4j  
@Service  
public class DeliveryIntegrationService {

    private final WebClient webClient;

    public DeliveryIntegrationService(WebClient.Builder webClientBuilder) {  
        // Cấu hình Connection Timeout cứng là 5 giây cho Netty HttpClient  
        HttpClient httpClient \= HttpClient.create()  
                .option(ChannelOption.CONNECT\_TIMEOUT\_MILLIS, 5000\)  
                .responseTimeout(Duration.ofSeconds(5));

        // Khởi tạo WebClient với BaseURL và cấu hình HTTP Client ở trên  
        this.webClient \= webClientBuilder  
                .baseUrl("https://api.giaohangnhanh.vn/v1")  
                .clientConnector(new ReactorClientHttpConnector(httpClient))  
                .build();  
    }

    /\*\*  
     \* Gửi yêu cầu tạo đơn hàng bất đồng bộ sang đối tác giao vận  
     \*/  
    public Mono\<String\> syncOrderToPartner(OrderDTO orderPayload) {  
        log.info("Bắt đầu đồng bộ đơn hàng {} sang đối tác giao vận...", orderPayload.getId());

        return webClient.post()  
                .uri("/orders/create")  
                .bodyValue(orderPayload)  
                .retrieve()  
                .bodyToMono(String.class) // Mapping response thành String (hoặc DTO của em)  
                  
                // Cơ chế Retry an toàn: Thử lại 3 lần, mỗi lần cách nhau 2 giây  
                .retryWhen(Retry.backoff(3, Duration.ofSeconds(2))  
                        // Chỉ retry khi gặp lỗi do kết nối mạng hoặc Timeout  
                        .filter(throwable \-\> throwable instanceof WebClientRequestException ||   
                                             throwable instanceof TimeoutException)  
                          
                        // Xử lý khi đã cạn kiệt số lần retry  
                        .onRetryExhaustedThrow((retryBackoffSpec, retrySignal) \-\> {  
                            log.error("CẢNH BÁO: Đã thử lại 3 lần nhưng vẫn thất bại khi đồng bộ đơn {}\! Lỗi: {}",   
                                    orderPayload.getId(), retrySignal.failure().getMessage());  
                              
                            // Ném ra ngoại lệ rõ ràng để Controller hoặc tầng trên bắt lấy  
                            return new DeliverySyncException(  
                                    "Không thể đồng bộ đơn hàng " \+ orderPayload.getId() \+ " sau 3 lần thử.",   
                                    retrySignal.failure());  
                        })  
                )  
                // Các hook logging theo sát vòng đời của Reactive stream  
                .doOnSuccess(response \-\> log.info("Đồng bộ thành công đơn hàng {}", orderPayload.getId()))  
                .doOnError(error \-\> log.error("Lỗi trong tiến trình đồng bộ đơn hàng {}: {}",   
                                              orderPayload.getId(), error.getMessage()));  
    }  
}

// Custom Exception để dễ quản lý luồng lỗi  
class DeliverySyncException extends RuntimeException {  
    public DeliverySyncException(String message, Throwable cause) {  
        super(message, cause);  
    }  
}

// DTO giả định  
class OrderDTO {  
    private String id;  
    public String getId() { return id; }  
    // Getters, setters, fields...  
}

Với cấu trúc này, khi em gọi syncOrderToPartner, Thread sẽ không hề bị block. Khi API đối tác phản hồi, một event sẽ được trigger để thực thi đoạn code bên trong .doOnSuccess() hoặc trả lỗi về cho client. Em hãy thử đưa vào dự án và kiểm tra log nhé\!

