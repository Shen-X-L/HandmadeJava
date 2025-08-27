package util.common.model;

import org.springframework.http.ResponseEntity;

public class Result<T> {
    public final boolean success;
    public final String message;  // 通用提示信息 显示自定义Message
    public final T data;
    public final IErrorCode error;     // 结构化错误详情（可选）

    public Result(boolean success, String message, T data, IErrorCode error) {
        this.success = success;
        this.message = message;
        this.data = data;
        this.error = error;
    }
    // 成功响应（带数据和消息）
    public static <T> Result<T> success(String message, T data) {
        return new Result<>(true, message, data, null);
    }

    // 成功响应（仅数据）
    public static <T> Result<T> success(T data) {
        return success("操作成功", data);
    }

    // 失败响应（带错误码和消息）
    public static <T> Result<T> fail(IErrorCode errorCode, String message) {
        return new Result<>(false,message,null,errorCode);
    }

    public static <T> Result<T> fail(IErrorCode errorCode) {
        return fail(errorCode, errorCode.getMessage());
    }

    public ResponseEntity<Result<T>> buildFailResponse() {
        return ResponseEntity.status(error.getHttpStatus()).body(this);
    }
    public ResponseEntity<Result<T>> buildSuccessResponse() {
        return ResponseEntity.ok(this);
    }
    public static <T> ResponseEntity<Result<T>> buildResponse(Result<T> result) {
        return result.isSuccess() ? result.buildSuccessResponse() : result.buildFailResponse();
    }
    public ResponseEntity<Result<T>> buildResponse() {
        return buildResponse(this);
    }

    public boolean isSuccess() {
        return success;
    }

    public String getMessage() {return message;}

    public T getData() {return data;}

    public IErrorCode getError() {return error;}
}