package util.common.model;

import org.springframework.http.HttpStatus;

public interface IErrorCode {
    String getCode();
    String getMessage();
    HttpStatus getHttpStatus();

    static IErrorCode fromCode(String code) {
        return null;
    }
}
