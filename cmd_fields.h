#ifndef CMD_FIELDS_H
#define CMD_FIELDS_H
/*
 * cmd_fields.h  -  key 의 field 정보 조회/관리 (타입 자동 판별)
 *
 *   FIELDS     key               등록된 field 이름 목록
 *   FIELDREFS  key               [field, 참조 행 수, ...]        (스키마형 타입만)
 *   FIELDDEL   key field [...]   참조 행이 0 인 field 의 정보만 삭제 (스키마형 타입만)
 *   FIELDPRUNE key               참조 행이 0 인 field 정보를 모두 삭제 (스키마형 타입만)
 *
 *   타입      FIELDS 반환 내용                                  순서
 *   HSET      해시에 현재 존재하는 field   (= HKEYS)            해시 순서(비정렬)
 *   ZHSET     현재 존재하는 field          (= ZHKEYS)           score 오름차순
 *   BHSET     스키마에 등록된 field        (= BHFIELDS)         field id 순서
 *   LHSET     스키마에 등록된 field        (= LHFIELDS)         field id 순서
 *   CHSET     스키마에 등록된 field        (= CHFIELDS)         field id 순서
 *
 *   - HSET / ZHSET 은 field 를 지우면 정보도 함께 사라지므로 FIELDREFS/FIELDDEL/
 *     FIELDPRUNE 는 ERROR. (HDEL / ZHDEL 사용)
 *   - BHSET/LHSET/CHSET 은 행에서 값을 지워도 스키마에는 field 정보가 남는다.
 *     FIELDDEL/FIELDPRUNE 가 그 정보만 지운다 (행/값은 건드리지 않는다).
 *     삭제된 슬롯의 id 는 새 field 가 등록될 때 재사용된다.
 *   - key 가 없으면 빈 배열(FIELDDEL 은 0). field 개념이 없는 타입은 ERROR.
 */
#include "mredis_types.h"
#include "mredis_core.h"

s_replyObject *cmd_fields(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_fieldrefs(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_fielddel(MRedisHandle *h, string_t *args[], uint32_t argc);
s_replyObject *cmd_fieldprune(MRedisHandle *h, string_t *args[], uint32_t argc);

#endif /* CMD_FIELDS_H */
