add_executable(ceph_test_cls_percolator
  test_cls_percolator.cc
)
target_link_libraries(ceph_test_cls_percolator
  librados
  global
  ${EXTRALIBS}
  ${CMAKE_DL_LIBS})
install(TARGETS
  ceph_test_cls_percolator
  DESTINATION ${CMAKE_INSTALL_BINDIR})

add_executable(ceph_test_cls_percolator_bank
  test_cls_percolator_bank.cc
)
target_link_libraries(ceph_test_cls_percolator_bank
  librados
  global
  ${EXTRALIBS}
  ${CMAKE_DL_LIBS})
install(TARGETS
  ceph_test_cls_percolator_bank
  DESTINATION ${CMAKE_INSTALL_BINDIR})
